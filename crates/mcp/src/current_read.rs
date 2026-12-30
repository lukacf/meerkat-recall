//! Current source support and ABAC projections used by retained MCP reads.

use elephant_policy::RecordView;
use elephant_storage::read_eligibility::{
    withhold_on_integrity, CurrentRead, ReadEligibility, ReadView,
};
use elephant_types::public_error::{ErrorCode, PublicError};
use elephant_types::records::{BaseFields, HasSecurity};

use crate::handlers::ToolContext;
use crate::{McpError, McpResult};

/// Evaluate the current source/lineage envelope with the existing read scope.
#[must_use]
pub fn authorized(ctx: &ToolContext, base: &BaseFields, scope: &str) -> bool {
    ctx.authz
        .evaluate_view(
            &ctx.principal,
            RecordView {
                space_id: &base.space_id,
                security: &base.security,
                subjects: &base.subjects,
                subjects_state: base.subjects_state,
            },
            scope,
        )
        .is_ok()
}

/// Memo scope of root projections: the read scope and the caller class.
///
/// Snapshot-closure verdicts are reused only within one request, under the
/// same scope, and only when the per-record authorization makes the same
/// decisions again (see `elephant_storage::read_closure_memo`).
#[must_use]
pub fn closure_scope(ctx: &ToolContext, scope: &str) -> String {
    use sha2::{Digest, Sha256};
    fn sorted(set: &std::collections::HashSet<String>) -> std::collections::BTreeSet<&String> {
        set.iter().collect()
    }
    // Exhaustive destructuring: a new principal field must be considered here.
    let elephant_policy::Principal {
        space_id,
        scopes,
        clearances,
        subject_allowlist,
        purpose,
    } = &ctx.principal;
    let clearances: Vec<_> = clearances
        .iter()
        .map(|clearance| {
            let elephant_policy::Clearance {
                policy_id,
                max_level,
                labels,
                handling_allow,
            } = clearance;
            serde_json::json!([policy_id, max_level, sorted(labels), sorted(handling_allow)])
        })
        .collect();
    let caller = serde_json::json!([
        space_id,
        sorted(scopes),
        clearances,
        subject_allowlist.as_ref().map(|subjects| subjects
            .iter()
            .map(ToString::to_string)
            .collect::<std::collections::BTreeSet<_>>()),
        sorted(purpose),
    ]);
    format!(
        "mcp-read:{scope}:{}",
        hex::encode(Sha256::digest(caller.to_string().as_bytes()))
    )
}

#[cfg(test)]
thread_local! {
    /// Test control: records projected by [`filter`] / [`filter_first`] on this thread.
    pub(crate) static PROJECTED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Test control: projection passes on this thread, each ending in one
    /// fresh fence verification.
    pub(crate) static PASSES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Preserve eligible independent content while dropping obsolete source support.
///
/// # Errors
/// Returns storage errors instead of turning an unavailable store into no matches.
pub async fn filter<T: CurrentRead + HasSecurity>(
    ctx: &ToolContext,
    records: Vec<T>,
    scope: &str,
) -> McpResult<Vec<T>> {
    filter_first(ctx, records, scope, usize::MAX).await
}

/// [`filter`] that stops projecting once `wanted` records are visible.
///
/// Returns the first `wanted` visible records in input order, exactly as
/// [`filter`] followed by a truncation would return them. Records after the
/// stopping point are not projected, so a failure projecting them would raise
/// is not observed. The batch fence still covers every record that was
/// projected.
///
/// # Errors
/// Returns storage errors instead of turning an unavailable store into no matches.
pub async fn filter_first<T: CurrentRead + HasSecurity>(
    ctx: &ToolContext,
    records: Vec<T>,
    scope: &str,
    wanted: usize,
) -> McpResult<Vec<T>> {
    Ok(filter_bounded(ctx, records, scope, wanted, None).await?.0)
}

/// [`filter_first`] that also stops once `deadline` has passed.
///
/// The deadline is checked before every projection after the first (the
/// first record always runs). Returns the visible records in input order and
/// whether the deadline left records unprojected. The batch fence still
/// covers every record that was projected.
///
/// # Errors
/// Returns storage errors instead of turning an unavailable store into no matches.
pub async fn filter_bounded<T: CurrentRead + HasSecurity>(
    ctx: &ToolContext,
    records: Vec<T>,
    scope: &str,
    wanted: usize,
    deadline: Option<std::time::Instant>,
) -> McpResult<(Vec<T>, bool)> {
    filter_view(ctx, records, scope, wanted, deadline, true).await
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the eligibility reader through projection and final current-state verification."
)]
pub(crate) async fn filter_view<T: CurrentRead + HasSecurity>(
    ctx: &ToolContext,
    records: Vec<T>,
    scope: &str,
    wanted: usize,
    deadline: Option<std::time::Instant>,
    view: impl Into<ReadView>,
) -> McpResult<(Vec<T>, bool)> {
    let view = view.into();
    // Top-level records skip the per-record trailing recheck; the check after
    // the loop covers every observation of the batch before any record is used.
    #[cfg(test)]
    PASSES.with(|passes| passes.set(passes.get() + 1));
    let reader = ReadEligibility::new(ctx.storage.clone());
    // Root projections share verified closure nodes; action-state projection
    // authorizes with dependency scopes and does not use this handle.
    let scoped = reader.with_closure_scope(&closure_scope(ctx, scope));
    let mut visible = Vec::with_capacity(records.len().min(wanted));
    let mut cut = false;
    let start = std::time::Instant::now();
    let mut reviews = std::time::Duration::ZERO;
    let count = records.len();
    // A window can never pass the visible prefix, even if every review passes.
    let batch_reviews =
        scope == "read:assertion" && deadline.is_none() && wanted > 1 && !ctx.storage.is_embedded();
    let mut pending = Vec::new();
    let authorize_dependency = |base: &BaseFields| {
        let scope = elephant_storage::action_disposition::dependency_scope(base.id.table());
        authorized(ctx, base, scope)
    };
    let mut remaining = records.into_iter();
    for index in 0..count {
        if visible.len() >= wanted {
            break;
        }
        if index > 0 && deadline.is_some_and(|deadline| std::time::Instant::now() >= deadline) {
            cut = true;
            break;
        }
        #[cfg(test)]
        PROJECTED.with(|projected| projected.set(projected.get() + 1));
        if scope == "read:assertion" && index % 32 == 0 && deadline.is_none() && wanted > 1 {
            Box::pin(reader.prefetch_assertion_support(remaining.as_slice())).await;
        }
        let Some(record) = remaining.next() else {
            break;
        };
        let root = record.read_base().clone();
        let root_allowed = ctx
            .authz
            .authorize_record_read(&ctx.principal, &record, scope)
            .is_ok();
        let authorize = |base: &BaseFields| {
            if base.id == root.id && base.space_id == root.space_id {
                // A Source read projects its immutable published envelope after
                // checking the current envelope. Acceptance updates the current
                // row's timestamp independently of that immutable snapshot.
                // Both envelopes still need their own authorization; Source's
                // HasSecurity view is exactly its BaseFields access attributes.
                root_allowed
                    && (*base == root
                        || (base.id.table() == elephant_types::TableName::Source
                            && authorized(ctx, base, scope)))
            } else {
                authorized(ctx, base, scope)
            }
        };
        let failure = match scoped.project_in_batch(record, &authorize).await {
            Ok(Some(record)) => {
                pending.push(record);
                None
            }
            Ok(None) => None,
            Err(error) => Some(error),
        };
        // Finish preceding reviews before handling a later eligibility failure.
        if batch_reviews
            && failure.is_none()
            && pending.len() < wanted - visible.len()
            && (index + 1) % 32 != 0
            && remaining.len() != 0
        {
            continue;
        }
        if !pending.is_empty() {
            let review_start = std::time::Instant::now();
            let reviewed = reader
                .project_reviews(std::mem::take(&mut pending), &authorize_dependency, view)
                .await;
            for (record, result) in reviewed {
                match result {
                    Ok(true) => visible.push(record),
                    Ok(false) => {}
                    Err(error) => {
                        withhold_on_integrity(error, "mcp", record.read_base())?;
                        ctx.count_withheld();
                    }
                }
            }
            reviews += review_start.elapsed();
        }
        if let Some(error) = failure {
            withhold_on_integrity(error, "mcp", &root)?;
            ctx.count_withheld();
        }
    }
    let projected = start.elapsed();
    let verified = reader.verify_current().await;
    if scope == "read:assertion" {
        tracing::info!(target: "recall_assertion_search", surface = "mcp",
            candidates = count, examined = count - remaining.len(), visible = visible.len(),
            eligibility_us = projected.saturating_sub(reviews).as_micros(),
            review_us = reviews.as_micros(), verify_us = start.elapsed().saturating_sub(projected).as_micros(),
            fence_ok = verified.is_ok(), "assertion projection");
    }
    verified?;
    Ok((visible, cut))
}

/// Require one eligible current record for a direct read.
///
/// # Errors
/// Storage, action-state and final response-fence failures from [`filter`]
/// propagate unchanged and take precedence. A read that completes with no
/// eligible record is `no_visible_record`: a generic, non-retryable
/// not-found, as on the HTTP route.
pub async fn require<T: CurrentRead + HasSecurity>(
    ctx: &ToolContext,
    record: T,
    scope: &str,
) -> McpResult<T> {
    filter(ctx, vec![record], scope)
        .await?
        .into_iter()
        .next()
        .ok_or_else(no_visible_record)
}

/// The outcome of a completed direct read that left no eligible record.
///
/// The empty result combines denied dependencies, missing or obsolete support
/// and other ineligibility, so it names no cause, record, class or policy. It
/// is not retryable: repeating the unchanged request against the unchanged
/// state cannot succeed, though later source, grant or policy changes may.
fn no_visible_record() -> McpError {
    McpError::Public(PublicError::new(
        ErrorCode::NotFound,
        "Requested authorized record was not found",
    ))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]
    use super::*;
    use elephant_storage::{EntityRepository, RelRepository, Repository, SourceRepository};
    use elephant_types::records::{
        base::SubjectsState, entity::EntityType, rel::ClaimStatus, Entity, Rel, Source, SourceType,
    };
    use elephant_types::{Link, RecordId, TableName};

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture owners through all authorization, result and state assertions in this control."
    )]
    async fn root_derived_subjects_do_not_replace_parent_authorization() {
        let storage = elephant_storage::StorageClient::new_embedded()
            .await
            .unwrap();
        let allowed = EntityRepository::new(storage.clone())
            .create(Entity::new(
                BaseFields::new(
                    RecordId::new_v4(TableName::Entity),
                    "subjects".into(),
                    "fixture".into(),
                ),
                EntityType::new("person"),
                "Allowed root".into(),
            ))
            .await
            .unwrap();
        let denied = EntityRepository::new(storage.clone())
            .create(Entity::new(
                BaseFields::new(
                    RecordId::new_v4(TableName::Entity),
                    "subjects".into(),
                    "fixture".into(),
                ),
                EntityType::new("person"),
                "PRIVATE ROOT CANARY".into(),
            ))
            .await
            .unwrap();
        assert!(allowed.base.subjects.is_empty());
        let ctx = ToolContext::with_authz(
            storage.clone(),
            std::sync::Arc::new(crate::authz::AuthzService::new()),
            elephant_policy::Principal {
                space_id: "subjects".into(),
                scopes: std::collections::HashSet::from([
                    "read:entity".into(),
                    "read:relationship".into(),
                ]),
                clearances: vec![elephant_policy::Clearance {
                    policy_id: "default".into(),
                    max_level: 0,
                    labels: std::collections::HashSet::new(),
                    handling_allow: std::collections::HashSet::new(),
                }],
                subject_allowlist: Some(std::collections::HashSet::from([allowed.base.id.clone()])),
                purpose: std::collections::HashSet::new(),
            },
        );
        let visible = filter(&ctx, vec![denied.clone(), allowed.clone()], "read:entity")
            .await
            .unwrap();
        assert_eq!(visible.len(), 1);
        assert_eq!(visible[0].base.id, allowed.base.id);
        assert!(!serde_json::to_string(&visible)
            .unwrap()
            .contains("PRIVATE ROOT CANARY"));

        let relationship = Rel {
            base: BaseFields::new(
                RecordId::new_v4(TableName::Rel),
                "subjects".into(),
                "fixture".into(),
            ),
            subject: Link::new(allowed.base.id.clone()),
            object: Link::new(allowed.base.id.clone()),
            rel_type: "related_to".into(),
            status: ClaimStatus::Approved,
            confidence: 1.0,
            validity_window: None,
            evidence: vec![],
            temporal_audit: None,
        };
        // No BaseFields subjects: real endpoint-derived subjects authorize it.
        let relationship = RelRepository::new(storage.clone())
            .create(relationship.clone())
            .await
            .unwrap();
        let visible = filter(&ctx, vec![relationship.clone()], "read:relationship")
            .await
            .unwrap();
        assert_eq!(visible.len(), 1);
        assert_eq!(visible[0].base.id, relationship.base.id);

        let mut outside = relationship.clone();
        outside.base.id = RecordId::new_v4(TableName::Rel);
        outside.base.subjects = vec![Link::new(allowed.base.id.clone())];
        outside.base.subjects_state = SubjectsState::Complete;
        outside.object = Link::new(denied.base.id.clone());
        outside.rel_type = "PRIVATE ENDPOINT CANARY".into();
        let outside = RelRepository::new(storage.clone())
            .create(outside)
            .await
            .unwrap();
        let visible = filter(&ctx, vec![outside], "read:relationship")
            .await
            .unwrap();
        assert!(
            visible.is_empty(),
            "partial explicit subjects cannot hide an outside endpoint"
        );

        let mut source = Source::new(
            BaseFields::new(
                RecordId::new_v4(TableName::Source),
                "subjects".into(),
                "fixture".into(),
            ),
            SourceType::Manual,
            "private-source-hash".into(),
        );
        source.base.security.level = 8;
        source.base.subjects = vec![Link::new(allowed.base.id.clone())];
        source.base.subjects_state = SubjectsState::Complete;
        let source = Repository::create(&SourceRepository::new(storage.clone()), source)
            .await
            .unwrap();
        let mut source_backed = relationship;
        source_backed.base.id = RecordId::new_v4(TableName::Rel);
        source_backed.base.provenance.sources.push(source.base.id);
        let source_backed = RelRepository::new(storage.clone())
            .create(source_backed)
            .await
            .unwrap();
        let visible = filter(&ctx, vec![source_backed], "read:relationship")
            .await
            .unwrap();
        assert!(
            visible.is_empty(),
            "root authorization cannot authorize the classified parent"
        );
    }

    /// Space-scoped entity reads at clearance 0 for the empty-read controls.
    fn fence_context(storage: &elephant_storage::StorageClient) -> ToolContext {
        ToolContext::new(
            storage.clone(),
            elephant_policy::Principal {
                space_id: "fence".into(),
                scopes: std::collections::HashSet::from(["read:entity".into()]),
                clearances: vec![elephant_policy::Clearance {
                    policy_id: "default".into(),
                    max_level: 0,
                    labels: std::collections::HashSet::new(),
                    handling_allow: std::collections::HashSet::new(),
                }],
                subject_allowlist: None,
                purpose: std::collections::HashSet::new(),
            },
        )
    }

    #[tokio::test]
    async fn assertion_reviews_overlap_only_inside_the_required_prefix() {
        use elephant_storage::read_eligibility::{ReadAuthorization, RECORD_INTEGRITY_VERDICTS};
        use elephant_storage::{StorageError, StorageResult};
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        };

        #[derive(Clone, serde::Serialize)]
        struct Probe {
            base: BaseFields,
            index: usize,
            #[serde(skip)]
            active: Arc<AtomicUsize>,
            #[serde(skip)]
            peak: Arc<AtomicUsize>,
        }
        impl HasSecurity for Probe {
            fn space_id(&self) -> &str {
                &self.base.space_id
            }
            fn security(&self) -> &elephant_types::records::Security {
                &self.base.security
            }
        }
        #[async_trait::async_trait]
        impl CurrentRead for Probe {
            fn read_base(&self) -> &BaseFields {
                &self.base
            }
            async fn retain_current(
                &mut self,
                _: &ReadEligibility,
                _: &ReadAuthorization<'_>,
            ) -> StorageResult<bool> {
                assert!(self.index < 10, "projected past the last needed row");
                Ok(true)
            }
            async fn project_for_read(
                &mut self,
                _: &ReadEligibility,
                _: &ReadAuthorization<'_>,
                _: ReadView,
            ) -> StorageResult<bool> {
                let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
                self.peak.fetch_max(active, Ordering::SeqCst);
                tokio::task::yield_now().await;
                if self.index == 0 {
                    tokio::task::yield_now().await;
                }
                self.active.fetch_sub(1, Ordering::SeqCst);
                match self.index {
                    2 => Ok(false),
                    3 => Err(StorageError::DataIntegrityError(
                        RECORD_INTEGRITY_VERDICTS[0].into(),
                    )),
                    _ => Ok(true),
                }
            }
        }

        let storage = elephant_storage::StorageClient::new_memory().await.unwrap();
        crate::retrieval_test_support::initialize_source_support(&storage)
            .await
            .unwrap();
        let mut ctx = fence_context(&storage);
        ctx.principal.scopes.insert("read:assertion".into());
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let rows: Vec<_> = (0..12)
            .map(|index| Probe {
                base: BaseFields::new(
                    RecordId::new_v4(TableName::Assertion),
                    "fence".into(),
                    "fixture".into(),
                ),
                index,
                active: active.clone(),
                peak: peak.clone(),
            })
            .collect();
        let visible = filter_first(&ctx, rows.clone(), "read:assertion", 8)
            .await
            .unwrap();
        assert_eq!(
            visible.iter().map(|row| row.index).collect::<Vec<_>>(),
            [0, 1, 4, 5, 6, 7, 8, 9]
        );
        assert_eq!(peak.swap(0, Ordering::SeqCst), 4);
        let (first, cut) = filter_bounded(
            &ctx,
            rows,
            "read:assertion",
            8,
            Some(std::time::Instant::now()),
        )
        .await
        .unwrap();
        drop(ctx);
        assert!(cut);
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].index, 0);
        assert_eq!(peak.load(Ordering::SeqCst), 1);
    }

    struct EmptyReadFixture {
        source: Source,
        /// Readable root backed by the readable source.
        eligible: Entity,
        /// Readable root whose cited source does not exist.
        unsupported: Entity,
        /// Readable root whose only source is above the caller's clearance.
        denied_dependency: Entity,
        /// Root above the caller's clearance.
        denied_root: Entity,
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep both repositories alive while the fixture rows are created."
    )]
    async fn empty_read_fixture(storage: &elephant_storage::StorageClient) -> EmptyReadFixture {
        let base =
            |table| BaseFields::new(RecordId::new_v4(table), "fence".into(), "fixture".into());
        let sources = SourceRepository::new(storage.clone());
        let source = Repository::create(
            &sources,
            Source::new(
                base(TableName::Source),
                SourceType::Manual,
                "visible".into(),
            ),
        )
        .await
        .unwrap();
        let mut classified = Source::new(
            base(TableName::Source),
            SourceType::Manual,
            "PRIVATE SOURCE CANARY".into(),
        );
        classified.base.security.level = 8;
        let classified = Repository::create(&sources, classified).await.unwrap();
        let entities = EntityRepository::new(storage.clone());
        let entity = |name: &str, cited: Option<RecordId>, level: i32| {
            let mut entity = Entity::new(
                base(TableName::Entity),
                EntityType::new("person"),
                name.into(),
            );
            entity.base.provenance.sources.extend(cited);
            entity.base.security.level = level;
            entity
        };
        EmptyReadFixture {
            eligible: entities
                .create(entity("eligible", Some(source.base.id.clone()), 0))
                .await
                .unwrap(),
            unsupported: entities
                .create(entity(
                    "PRIVATE UNSUPPORTED CANARY",
                    Some(RecordId::new_v4(TableName::Source)),
                    0,
                ))
                .await
                .unwrap(),
            denied_dependency: entities
                .create(entity(
                    "PRIVATE DEPENDENCY CANARY",
                    Some(classified.base.id),
                    0,
                ))
                .await
                .unwrap(),
            denied_root: entities
                .create(entity("PRIVATE ROOT CANARY", None, 8))
                .await
                .unwrap(),
            source,
        }
    }

    async fn initialized_stores() -> Vec<elephant_storage::StorageClient> {
        let embedded = elephant_storage::StorageClient::new_embedded()
            .await
            .unwrap();
        let memory = elephant_storage::StorageClient::new_memory().await.unwrap();
        crate::retrieval_test_support::initialize_source_support(&memory)
            .await
            .unwrap();
        vec![embedded, memory]
    }

    fn is_not_found(error: &McpError) -> bool {
        matches!(error, McpError::Public(public) if public.error_code == ErrorCode::NotFound)
    }

    /// A direct read that completes with no eligible record is the typed,
    /// non-retryable not-found, identical whatever left it empty: missing
    /// support, a denied dependency or a denied root. It names none of them.
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture stores and contexts alive through every outcome assertion."
    )]
    async fn a_completed_empty_direct_read_is_a_generic_not_found() {
        for storage in initialized_stores().await {
            let ctx = fence_context(&storage);
            let f = empty_read_fixture(&storage).await;
            let eligible = require(&ctx, f.eligible.clone(), "read:entity")
                .await
                .unwrap();
            assert_eq!(eligible.base.id, f.eligible.base.id);

            let mut errors = Vec::new();
            for record in [&f.unsupported, &f.denied_dependency, &f.denied_root] {
                let error = require(&ctx, record.clone(), "read:entity")
                    .await
                    .expect_err("a completed-empty read is an error");
                assert!(is_not_found(&error), "{error:?}");
                let McpError::Public(error) = error else {
                    unreachable!("checked above");
                };
                assert_eq!(error.error_code, ErrorCode::NotFound);
                assert!(!error.retryable);
                let shown = serde_json::to_string(&error).unwrap();
                for hidden in [
                    record.base.id.to_string(),
                    record.display_name.clone(),
                    "PRIVATE".to_string(),
                    "source".to_string(),
                    "clearance".to_string(),
                ] {
                    assert!(!shown.contains(&hidden), "{shown} names {hidden}");
                }
                errors.push(error);
            }
            assert!(
                errors.windows(2).all(|pair| pair[0] == pair[1]),
                "the cause of an empty read is not distinguishable: {errors:?}"
            );
        }
    }

    /// A real storage failure stays a storage failure, also for a record that
    /// would otherwise have been an empty read: it never becomes not-found.
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture stores and contexts alive through every outcome assertion."
    )]
    async fn a_real_storage_failure_is_not_a_not_found() {
        // Without the source-support fence migration every support read fails.
        let storage = elephant_storage::StorageClient::new_memory().await.unwrap();
        let ctx = fence_context(&storage);
        let f = empty_read_fixture(&storage).await;
        for record in [f.eligible, f.unsupported] {
            let error = require(&ctx, record, "read:entity").await.unwrap_err();
            assert!(
                matches!(error, McpError::StorageError(_)),
                "storage failure keeps its type: {error:?}"
            );
        }
    }

    /// A final response-fence failure after an empty or a mixed batch is the
    /// fence conflict: never not-found, never zero results, never partial output.
    #[tokio::test]
    async fn a_final_fence_failure_after_empty_or_mixed_batches_wins() {
        for storage in initialized_stores().await {
            let ctx = fence_context(&storage);
            let f = empty_read_fixture(&storage).await;
            let mut empty_read = None;
            let mut mixed_read = None;
            let outcome = Box::pin(elephant_storage::read_eligibility::with_read_fence(
                storage.clone(),
                async {
                    // A mixed batch observes the source, then the source changes.
                    let mixed = vec![f.eligible.clone(), f.unsupported.clone()];
                    let visible = filter(&ctx, mixed.clone(), "read:entity").await.unwrap();
                    assert_eq!(visible.len(), 1);
                    SourceRepository::new(storage.clone())
                        .delete("fence", &f.source.base.id)
                        .await
                        .unwrap();
                    // An empty direct read and a mixed batch now fail their final check.
                    empty_read = Some(require(&ctx, f.unsupported.clone(), "read:entity").await);
                    mixed_read = Some(filter(&ctx, mixed, "read:entity").await);
                    visible
                },
            ))
            .await;
            assert!(
                outcome.is_err(),
                "the response fence rejects the early mixed output"
            );
            let empty_error = empty_read.unwrap().unwrap_err();
            assert!(
                matches!(empty_error, McpError::StorageError(_)) && !is_not_found(&empty_error),
                "{empty_error:?}"
            );
            let mixed_error = mixed_read.unwrap().unwrap_err();
            assert!(
                matches!(mixed_error, McpError::StorageError(_)) && !is_not_found(&mixed_error),
                "{mixed_error:?}"
            );
        }
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the store owner alive for every context built in this control."
    )]
    async fn closure_scope_names_the_read_scope_and_the_caller_class() {
        let storage = elephant_storage::StorageClient::new_embedded()
            .await
            .unwrap();
        let ctx = fence_context(&storage);
        let scope = closure_scope(&ctx, "read:event");
        // Set order inside the principal is not part of the caller class.
        let mut reordered = ctx.principal.clone();
        reordered.scopes = ["x", "read:entity", "y", "z"].map(Into::into).into();
        let mut original = ctx.principal.clone();
        original.scopes = ["z", "y", "read:entity", "x"].map(Into::into).into();
        assert_eq!(
            closure_scope(&ToolContext::new(storage.clone(), reordered), "read:event"),
            closure_scope(&ToolContext::new(storage.clone(), original), "read:event"),
        );
        assert_eq!(scope, closure_scope(&fence_context(&storage), "read:event"));
        assert_ne!(scope, closure_scope(&ctx, "read:entity"));
        let mut cleared = ctx.principal.clone();
        cleared.clearances[0].max_level = 1;
        assert_ne!(
            scope,
            closure_scope(&ToolContext::new(storage.clone(), cleared), "read:event")
        );
        let mut restricted = ctx.principal;
        restricted.subject_allowlist = Some(std::collections::HashSet::new());
        assert_ne!(
            scope,
            closure_scope(&ToolContext::new(storage, restricted), "read:event")
        );
    }
}

#[cfg(test)]
#[path = "current_read_review_tests.rs"]
mod review_tests;
