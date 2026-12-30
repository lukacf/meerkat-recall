//! Explicit owner action closure. Original claims and timeline rows stay intact.
//! A canonical receipt and inherited audit distinguish closure from truth status.
use crate::canonical_commit::{
    source_support_fingerprint, CanonicalCommit, CanonicalEffect, CanonicalMaintenanceContext,
    CanonicalMaintenanceOrigin, CanonicalPlan, CanonicalRecord, CanonicalRepository,
};
use crate::read_eligibility::{ReadAuthorization, ReadEligibility};
use crate::source_publication::{conflict, integrity, stable_key};
use crate::{
    AssertionRepository, AuditLogRepository, Repository, StorageClient, StorageError, StorageResult,
};
use chrono::{DateTime, Utc};
use elephant_types::records::assertion::EvidenceSpan;
use elephant_types::records::base::{BaseFields, Security};
use elephant_types::records::{AuditAction, AuditLog};
use elephant_types::{RecordId, TableName};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Explicit owner decision for one exact action; actor authority comes from the caller.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloseActionInput {
    /// Exact `requires_action` assertion to close or whose closure is recorded.
    pub action_id: RecordId,
    /// Resolved entity that must match the exact target action.
    pub subject_entity: RecordId,
    /// Verified original evidence span supporting the explicit owner decision.
    pub owner_statement: EvidenceSpan,
    /// Nonempty owner closure explanation, bounded to 4096 UTF-8 bytes.
    pub reason: String,
    /// Explicit effective timestamp of the owner decision.
    pub effective_at: DateTime<Utc>,
}
/// Durable owner closure receipt, independent of the original claim's truth or status.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActionDisposition {
    /// Immediately preceding authenticated word; absent on the original closure.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_disposition: Option<String>,
    /// Version of the serialized historical proof.
    pub version: u32,
    /// Recorded `closed_by_owner` disposition, separate from truth and resolution status.
    pub state: String,
    /// Exact `requires_action` assertion to close or whose closure is recorded.
    pub action_id: RecordId,
    /// Resolved entity that must match the exact target action.
    pub subject_entity: RecordId,
    /// Nonempty owner closure explanation, bounded to 4096 UTF-8 bytes.
    pub reason: String,
    /// Explicit effective timestamp of the owner decision.
    pub effective_at: DateTime<Utc>,
    /// Actual timestamp of the canonical closure transaction.
    pub recorded_at: DateTime<Utc>,
    /// Comes from the authenticated principal, never source metadata.
    pub actor: String,
    /// Verified original evidence span supporting the explicit owner decision.
    pub owner_statement: EvidenceSpan,
    /// Canonical audit record identity created with this closure.
    pub audit_id: RecordId,
    /// Fingerprint of the exact audit row retained by the closure receipt.
    pub audit_fingerprint: String,
    /// Fingerprint of the authenticated actor and complete explicit request.
    pub request_fingerprint: String,
    /// Exact authorized target and evidence dependencies checked atomically.
    pub dependency_fingerprints: BTreeMap<RecordId, String>,
}
/// A declared policy baseline that owner closures read inside another domain.
///
/// Policy ids stay opaque to Recall: without this declaration an owner
/// closure whose inputs span policy domains is refused.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LegacyPolicyJoin {
    /// Policy whose exact baseline (level 0, no labels, no handling) is lifted.
    pub from: String,
    /// Complete envelope the baseline is read as; never less restrictive.
    #[serde(deserialize_with = "declared_envelope")]
    pub into: Security,
}

/// The declared envelope, decoded strictly: every field is required and an
/// unknown field is refused.
///
/// A stored record's [`Security`] decodes leniently (unknown fields ignored,
/// `labels` and `handling` defaulting to empty) so historical rows keep
/// reading. An operator declaration must not: a misspelt `labels` or
/// `handling` would otherwise silently drop the restriction it was meant to
/// add. Only this configuration parse is strict; record decoding is unchanged.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeclaredEnvelope {
    policy_id: String,
    level: i32,
    labels: Vec<String>,
    handling: Vec<String>,
}

fn declared_envelope<'de, D>(deserializer: D) -> Result<Security, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let DeclaredEnvelope {
        policy_id,
        level,
        labels,
        handling,
    } = DeclaredEnvelope::deserialize(deserializer)?;
    Ok(Security {
        policy_id,
        level,
        labels,
        handling,
    })
}
impl LegacyPolicyJoin {
    /// Serve setting holding the JSON declaration; unset means no join.
    pub const ENV: &'static str = "RECALL_LEGACY_POLICY_JOIN";
    /// Parse and validate one JSON declaration.
    ///
    /// # Errors
    /// Returns a description when the JSON is malformed or the declaration is
    /// empty, negative or maps a policy onto itself.
    pub fn parse(raw: &str) -> Result<Self, String> {
        let join: Self = serde_json::from_str(raw)
            .map_err(|error| format!("{} is not a valid declaration: {error}", Self::ENV))?;
        if join.from.trim().is_empty()
            || join.into.policy_id.trim().is_empty()
            || join.from == join.into.policy_id
            || join.into.level < 0
        {
            return Err(format!(
                "{} needs distinct nonempty policies and a nonnegative level",
                Self::ENV
            ));
        }
        Ok(join)
    }
    /// Read the serve setting. Unset or empty is `None`, today's refusal.
    ///
    /// # Errors
    /// Returns a description when the setting is present but invalid.
    pub fn from_env() -> Result<Option<Self>, String> {
        match std::env::var(Self::ENV) {
            Ok(raw) if !raw.trim().is_empty() => Self::parse(&raw).map(Some),
            Ok(_) | Err(std::env::VarError::NotPresent) => Ok(None),
            Err(std::env::VarError::NotUnicode(_)) => {
                Err(format!("{} is not valid UTF-8", Self::ENV))
            }
        }
    }
    fn lifts(&self, baseline: &Security, other: &Security) -> bool {
        baseline.is_baseline_of(&self.from) && other.policy_id == self.into.policy_id
    }
}
/// Bound on [`ActionDispositionRepository::close_replanning`] re-plans.
pub const CLOSE_REPLANS: usize = 3;
/// What an owner close rechecks before it re-plans at a newer space epoch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplanAuthority {
    /// Never re-plan: a moved epoch fails the close.
    Never,
    /// The caller's signed token is its whole authority.
    Token,
    /// The caller's space grant must still be active at this generation.
    Grant {
        /// Authenticated subject the grant belongs to.
        subject: String,
        /// Grant generation the caller was attenuated by.
        generation: String,
    },
}
#[cfg(test)]
type BeforeCommitHook =
    dyn Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + Send + Sync;
/// Test-only pause between a close's plan and its commit.
#[cfg(test)]
#[derive(Clone, Default)]
pub(crate) struct BeforeCommit(Option<std::sync::Arc<BeforeCommitHook>>);
#[cfg(test)]
impl std::fmt::Debug for BeforeCommit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("BeforeCommit")
    }
}
/// Canonical, currently authorized owner closure and receipt reads.
#[derive(Debug, Clone)]
pub struct ActionDispositionRepository {
    client: StorageClient,
    legacy_join: Option<LegacyPolicyJoin>,
    #[cfg(test)]
    before_commit: BeforeCommit,
}
impl ActionDispositionRepository {
    /// Bind owner-action operations to an existing storage client.
    #[must_use]
    pub const fn new(client: StorageClient) -> Self {
        Self {
            client,
            legacy_join: None,
            #[cfg(test)]
            before_commit: BeforeCommit(None),
        }
    }
    /// Run `hook` after each close plan, just before its commit.
    #[cfg(test)]
    pub(crate) fn with_before_commit<F, Fut>(mut self, hook: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        self.before_commit = BeforeCommit(Some(std::sync::Arc::new(move || {
            Box::pin(hook()) as std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
        })));
        self
    }
    /// New closures may read a declared legacy baseline inside another domain.
    /// Existing closures are verified against their stored audit, never this.
    #[must_use]
    pub fn with_legacy_policy_join(mut self, legacy_join: Option<LegacyPolicyJoin>) -> Self {
        self.legacy_join = legacy_join;
        self
    }
    /// Begin before the adapter authorizes any input. Caller must separately
    /// require explicit action-management authority; metadata is not a grant.
    pub async fn begin(&self, space: &str) -> StorageResult<String> {
        CanonicalRepository::new(self.client.clone())
            .observe_epoch(space)
            .await?
            .ok_or_else(|| conflict("action space epoch absent"))
    }
    /// [`Self::close`] that survives unrelated commits landing during the close.
    ///
    /// Any canonical commit in the space moves its epoch, so a slow close
    /// starves under ordinary household writes. When only the epoch moved
    /// after the plan, re-plan from a newly observed epoch, at most
    /// [`CLOSE_REPLANS`] times, provided `authority` is still current then and
    /// the new plan has exactly the first plan's dependency fingerprints. A
    /// move before the first plan still fails: the caller authorized its
    /// inputs at `epoch`.
    ///
    /// # Errors
    /// As [`Self::close`]; a dependency that changed between plans is
    /// `canonical_dependency_changed`, and a moved epoch that cannot re-plan
    /// is `canonical_inputs_changed`.
    pub async fn close_replanning(
        &self,
        space: &str,
        epoch: String,
        actor: &str,
        input: CloseActionInput,
        authorize: &ReadAuthorization<'_>,
        authority: &ReplanAuthority,
    ) -> StorageResult<ActionDisposition> {
        let mut epoch = epoch;
        let mut planned = None;
        let mut replans = 0;
        loop {
            let closed = Box::pin(self.close_planned(
                space,
                epoch,
                actor,
                input.clone(),
                authorize,
                &mut planned,
                None,
            ))
            .await;
            match closed {
                // After the first plan, a move before a re-plan's own start
                // check is the same race.
                Err(StorageError::Conflict(code))
                    if matches!(
                        code.as_str(),
                        "canonical_inputs_changed" | "action authorization changed"
                    ) && planned.is_some()
                        && replans < CLOSE_REPLANS =>
                {
                    // Observe first: authority read now stays current up to
                    // the next commit, which rechecks this epoch.
                    epoch = self.begin(space).await?;
                    if !self.authority_current(space, authority).await? {
                        return Err(StorageError::Conflict(code));
                    }
                    replans += 1;
                }
                closed => return closed,
            }
        }
    }
    /// The authority a caller re-plans under: its signed token alone, or its
    /// space grant as it reads now. A caller whose grant cannot be read back
    /// never re-plans.
    ///
    /// # Errors
    /// Returns a storage error when the grant cannot be read.
    pub async fn replan_authority(
        &self,
        space: &str,
        subject: &str,
        token_only: bool,
    ) -> StorageResult<ReplanAuthority> {
        if token_only {
            return Ok(ReplanAuthority::Token);
        }
        Ok(
            match crate::space_grant_repository::SpaceGrantRepository::new(self.client.clone())
                .get(space, subject)
                .await?
            {
                Some(grant) if grant.active => ReplanAuthority::Grant {
                    subject: subject.to_owned(),
                    generation: grant.generation,
                },
                _ => ReplanAuthority::Never,
            },
        )
    }
    async fn authority_current(
        &self,
        space: &str,
        authority: &ReplanAuthority,
    ) -> StorageResult<bool> {
        Ok(match authority {
            ReplanAuthority::Never => false,
            ReplanAuthority::Token => true,
            ReplanAuthority::Grant {
                subject,
                generation,
            } => crate::space_grant_repository::SpaceGrantRepository::new(self.client.clone())
                .get(space, subject)
                .await?
                .is_some_and(|grant| grant.active && grant.generation == *generation),
        })
    }
    /// Close one exactly authorized action and atomically retain its audit and receipt.
    /// Refuses changed epochs, dependencies, target identity or conflicting prior closure.
    ///
    /// # Errors
    /// Returns a conflict when the space epoch moved since `epoch`, an input
    /// changed or another disposition closed the action first.
    pub async fn close(
        &self,
        space: &str,
        epoch: String,
        actor: &str,
        input: CloseActionInput,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<ActionDisposition> {
        Box::pin(self.close_planned(space, epoch, actor, input, authorize, &mut None, None)).await
    }
    /// Change an existing owner word under its exact visible fingerprint. An authenticated
    /// person can withdraw their own closure, then explicitly close the action again.
    ///
    /// # Errors
    /// Rejects a stale word, different withdrawing principal, unreadable evidence or moved epoch.
    #[allow(
        clippy::too_many_arguments,
        reason = "The operation binds the authenticated actor, evidence, epoch and exact preceding disposition."
    )]
    pub async fn change(
        &self,
        space: &str,
        epoch: String,
        actor: &str,
        input: CloseActionInput,
        withdraw: bool,
        previous: &str,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<ActionDisposition> {
        if previous.is_empty() || previous.len() > 256 {
            return Err(conflict("invalid preceding disposition"));
        }
        Box::pin(self.close_planned(
            space,
            epoch,
            actor,
            input,
            authorize,
            &mut None,
            Some((withdraw, previous)),
        ))
        .await
    }
    /// One close attempt. `planned` holds the first attempt's dependency
    /// fingerprints; a later attempt must plan exactly the same ones.
    #[expect(
        clippy::too_many_lines,
        reason = "Keep the ordered read, authorization and commit sequence in one place."
    )]
    #[allow(
        clippy::too_many_arguments,
        reason = "Every closure or withdrawal binds exact input and previous proof."
    )]
    async fn close_planned(
        &self,
        space: &str,
        epoch: String,
        actor: &str,
        input: CloseActionInput,
        authorize: &ReadAuthorization<'_>,
        planned: &mut Option<BTreeMap<RecordId, String>>,
        change: Option<(bool, &str)>,
    ) -> StorageResult<ActionDisposition> {
        validate_close_input(actor, &input)?;
        let canonical = CanonicalRepository::new(self.client.clone());
        if canonical.observe_epoch(space).await?.as_deref() != Some(epoch.as_str()) {
            return Err(conflict("action authorization changed"));
        }
        let reader = ReadEligibility::new(self.client.clone());
        let target = AssertionRepository::new(self.client.clone())
            .get(space, &input.action_id)
            .await?
            .ok_or_else(|| conflict("action unavailable"))?;
        if !action_target_matches(&target, &input.subject_entity)
            || reader.project(target.clone(), authorize).await?.is_none()
        {
            return Err(conflict("action target differs or is not authorized"));
        }
        let subject = crate::EntityRepository::new(self.client.clone())
            .get(space, &input.subject_entity)
            .await?
            .ok_or_else(|| conflict("action subject unavailable"))?;
        if reader.project(subject.clone(), authorize).await?.is_none() {
            return Err(conflict("action subject denied"));
        }
        let evidence = reader
            .evidence(space, &input.owner_statement, authorize)
            .await?
            .ok_or_else(|| conflict("owner statement unavailable or denied"))?;
        let fingerprint = transition_fingerprint(space, actor, &input, change)?;
        let key = transition_id(
            space,
            &input.action_id,
            change.map(|(_, previous)| previous),
        );
        if let Some(existing) =
            Box::pin(self.read_word(space, &input.action_id, &key, authorize)).await?
        {
            if existing.request_fingerprint != fingerprint {
                return Err(conflict("action is already closed by another disposition"));
            }
            if canonical.observe_epoch(space).await?.as_deref() != Some(epoch.as_str()) {
                return Err(conflict("action replay authorization changed"));
            }
            return Ok(existing);
        }
        let prior = if let Some((withdraw, previous)) = change {
            let word = Box::pin(self.latest_word(space, &input.action_id, authorize))
                .await?
                .ok_or_else(|| conflict("preceding owner word unavailable"))?;
            if word.request_fingerprint != previous
                || (word.state == "closed_by_owner") != withdraw
                || (withdraw && word.actor != actor)
            {
                return Err(conflict("preceding owner word changed"));
            }
            Some(word)
        } else {
            None
        };
        let mut dependencies = vec![
            CanonicalRecord::Assertion(Box::new(target.clone())),
            CanonicalRecord::Entity(Box::new(subject)),
            CanonicalRecord::Doc(Box::new(evidence.doc.clone())),
            CanonicalRecord::DocRevision(Box::new(evidence.revision.clone())),
        ];
        if let Some(node) = evidence.node {
            dependencies.push(
                CanonicalRecord::load(&self.client, space, &node.base.id)
                    .await?
                    .ok_or_else(|| conflict("owner evidence node changed"))?,
            );
        }
        if let Some(word) = prior {
            for id in word
                .dependency_fingerprints
                .keys()
                .chain(std::iter::once(&word.audit_id))
            {
                let dependency = CanonicalRecord::load(&self.client, space, id)
                    .await?
                    .ok_or_else(|| conflict("preceding owner evidence unavailable"))?;
                // latest_word checked the preceding statement in its own reader.
                // Its sources also belong in this transition's commit fences.
                if let CanonicalRecord::Source(source) = &dependency {
                    if !reader.source(source, authorize).await? {
                        return Err(conflict("preceding owner evidence unavailable"));
                    }
                }
                dependencies.push(dependency);
            }
        }
        let (sources, observed_sources) = reader.action_source_fences(space).await?;
        dependencies.extend(observed_sources);
        let (dependencies, dependency_fingerprints) = unique_dependencies(dependencies)?;
        match planned {
            Some(first) if *first != dependency_fingerprints => {
                return Err(conflict("canonical_dependency_changed"));
            }
            Some(_) => {}
            None => *planned = Some(dependency_fingerprints.clone()),
        }
        let (commit_id, result, audit) = make_disposition(
            space,
            actor,
            input,
            &target,
            &dependencies,
            dependency_fingerprints,
            &fingerprint,
            self.legacy_join.as_ref(),
            change,
        )?;
        reader.verify_current().await?;
        drop(reader);
        #[cfg(test)]
        if let Some(hook) = &self.before_commit.0 {
            hook().await;
        }
        let receipt = canonical
            .commit(CanonicalCommit {
                space_id: space.into(),
                commit_id,
                input_fingerprint: fingerprint,
                publication: None,
                maintenance: Some(CanonicalMaintenanceContext {
                    origin: CanonicalMaintenanceOrigin::IndependentMutation,
                    attempt: None,
                    sources,
                }),
                finalization: None,
                replay_output: Some(
                    serde_json::to_value(&result)
                        .map_err(|_| integrity("action disposition encoding"))?,
                ),
                plan: CanonicalPlan {
                    observed_epoch: epoch,
                    dependencies,
                    effects: vec![CanonicalEffect {
                        before: None,
                        after: Some(CanonicalRecord::AuditLog(Box::new(audit))),
                    }],
                    extension_effects: vec![],
                    outbox: vec![],
                    ..CanonicalPlan::default()
                },
            })
            .await?;
        drop(canonical);
        serde_json::from_value(
            receipt
                .replay_output
                .ok_or_else(|| integrity("action disposition result absent"))?,
        )
        .map_err(|_| integrity("action disposition result invalid"))
    }
    /// A retained receipt is not authority by shape alone: require its actual
    /// canonical commit, audit and every exact live authorized dependency.
    pub async fn current(
        &self,
        space: &str,
        action: &RecordId,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<Option<ActionDisposition>> {
        Ok(Box::pin(self.latest_word(space, action, authorize))
            .await?
            .filter(|word| word.state == "closed_by_owner"))
    }
    /// Last certified owner word, including explicit withdrawal, for this reader.
    ///
    /// # Errors
    /// Returns storage errors or a conflict when the evidence changes in flight.
    pub async fn latest_word(
        &self,
        space: &str,
        action: &RecordId,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<Option<ActionDisposition>> {
        let canonical = CanonicalRepository::new(self.client.clone());
        let epoch = canonical.observe_epoch(space).await?;
        let mut previous: Option<ActionDisposition> = None;
        loop {
            let prior = previous
                .as_ref()
                .map(|word| word.request_fingerprint.as_str());
            let key = transition_id(space, action, prior);
            if canonical.receipt_read_only(space, &key).await?.is_none() {
                if canonical.observe_epoch(space).await? != epoch {
                    return Err(conflict("action disposition dependencies changed"));
                }
                drop(canonical);
                return Ok(previous);
            }
            let Some(word) = Box::pin(self.read_word(space, action, &key, authorize)).await? else {
                return Ok(None);
            };
            if word.previous_disposition.as_deref() != prior
                || previous.as_ref().is_some_and(|p| {
                    word.state == p.state
                        || (word.state == "withdrawn_by_owner" && p.actor != word.actor)
                })
            {
                return Err(integrity("owner word history inconsistent"));
            }
            previous = Some(word);
        }
    }
    #[allow(
        clippy::too_many_lines,
        reason = "Verify the original receipt, actor, complete evidence closure, and final epoch before returning any owner word."
    )]
    async fn read_word(
        &self,
        space: &str,
        action: &RecordId,
        key: &str,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<Option<ActionDisposition>> {
        let canonical = CanonicalRepository::new(self.client.clone());
        let epoch = canonical.observe_epoch(space).await?;
        let Some(receipt) = canonical.receipt_read_only(space, key).await? else {
            return Ok(None);
        };
        let result: ActionDisposition = serde_json::from_value(
            receipt
                .replay_output
                .clone()
                .ok_or_else(|| integrity("action disposition result absent"))?,
        )
        .map_err(|_| integrity("action disposition result invalid"))?;
        validate_current_receipt(action, &receipt, &result)?;
        let audit = AuditLogRepository::new(self.client.clone())
            .get(space, &result.audit_id)
            .await?
            .ok_or_else(|| integrity("action audit absent"))?;
        if source_support_fingerprint(&audit)? != result.audit_fingerprint
            || audit.base.deleted_at.is_some()
            || audit.timestamp != result.recorded_at
            || audit.record != *action
            || audit.actor != result.actor
            || audit.reason.as_deref()
                != Some(format!("owner-action-disposition:{}", receipt.commit_id).as_str())
            || !authorize(&audit.base)
        {
            return Ok(None);
        }
        if !result.dependency_fingerprints.contains_key(action)
            || !result
                .dependency_fingerprints
                .contains_key(&result.subject_entity)
            || !result
                .dependency_fingerprints
                .contains_key(result.owner_statement.revision.id())
            || result.dependency_fingerprints.len() > 8192
        {
            return Err(integrity("action dependency closure invalid"));
        }
        let mut dependencies = Vec::new();
        for (id, fingerprint) in &result.dependency_fingerprints {
            let Some(row) = Box::pin(CanonicalRecord::load(&self.client, space, id)).await? else {
                return Ok(None);
            };
            if row.base().deleted_at.is_some()
                || !authorize(row.base())
                || row.fingerprint()? != *fingerprint
            {
                return Ok(None);
            }
            dependencies.push(row);
        }
        let input = CloseActionInput {
            action_id: result.action_id.clone(),
            subject_entity: result.subject_entity.clone(),
            owner_statement: result.owner_statement.clone(),
            reason: result.reason.clone(),
            effective_at: result.effective_at,
        };
        if transition_fingerprint(
            space,
            &result.actor,
            &input,
            result
                .previous_disposition
                .as_deref()
                .map(|p| (result.state == "withdrawn_by_owner", p)),
        )? != result.request_fingerprint
        {
            return Err(integrity("action disposition input differs"));
        }
        let reader = ReadEligibility::new(self.client.clone());
        let target = AssertionRepository::new(self.client.clone())
            .get(space, action)
            .await?
            .ok_or_else(|| conflict("action no longer available"))?;
        if !action_target_matches(&target, &result.subject_entity)
            || reader.project(target, authorize).await?.is_none()
            || Box::pin(reader.evidence(space, &result.owner_statement, authorize))
                .await?
                .is_none()
        {
            return Ok(None);
        }
        verify_original_plan(
            space,
            &receipt,
            &result,
            epoch.as_ref(),
            dependencies,
            audit,
        )?;
        reader.verify_current().await?;
        drop(reader);
        if canonical.observe_epoch(space).await? != epoch {
            return Err(conflict("action disposition dependencies changed"));
        }
        drop(canonical);
        Ok(Some(result))
    }
}
fn action_target_matches(target: &elephant_types::records::Assertion, subject: &RecordId) -> bool {
    (target
        .predicate_id
        .as_deref()
        .unwrap_or(&target.predicate_raw)
        == "requires_action"
        || target.temporal_scope.as_ref().is_some_and(|scope| {
            scope.kind == elephant_types::records::assertion::TemporalKind::Task
        }))
        && target.subject_entity.as_ref().map(elephant_types::Link::id) == Some(subject)
}
fn validate_close_input(actor: &str, input: &CloseActionInput) -> StorageResult<()> {
    if actor.is_empty()
        || actor.len() > 1024
        || input.action_id.table() != TableName::Assertion
        || input.subject_entity.table() != TableName::Entity
        || input.reason.trim().is_empty()
        || input.reason.len() > 4096
        || input.owner_statement.start >= input.owner_statement.end
    {
        return Err(integrity(
            "action disposition identity/reason/evidence invalid",
        ));
    }
    Ok(())
}
fn unique_dependencies(
    dependencies: Vec<CanonicalRecord>,
) -> StorageResult<(Vec<CanonicalRecord>, BTreeMap<RecordId, String>)> {
    let mut unique = BTreeMap::new();
    for dependency in dependencies {
        unique.insert(dependency.base().id.clone(), dependency);
    }
    let dependencies: Vec<_> = unique.into_values().collect();
    let dependency_fingerprints = dependencies
        .iter()
        .map(|row| Ok((row.base().id.clone(), row.fingerprint()?)))
        .collect::<StorageResult<_>>()?;
    Ok((dependencies, dependency_fingerprints))
}
fn validate_current_receipt(
    action: &RecordId,
    receipt: &crate::canonical_commit::CanonicalCommitReceipt,
    result: &ActionDisposition,
) -> StorageResult<()> {
    if !matches!(
        (
            result.version,
            result.previous_disposition.is_some(),
            result.state.as_str()
        ),
        (1, false, "closed_by_owner") | (2, true, "closed_by_owner" | "withdrawn_by_owner")
    ) || &result.action_id != action
        || receipt.historical_import.is_some()
        || receipt.publication_authority.is_some()
        || receipt.input_fingerprint != result.request_fingerprint
        || receipt.effect_ids != [result.audit_id.clone()]
        || !receipt.extension_ids.is_empty()
        || !receipt.outbox_ids.is_empty()
    {
        return Err(integrity("action disposition commit differs"));
    }
    Ok(())
}
#[expect(
    clippy::too_many_arguments,
    reason = "Every closure input is explicit; none is optional context."
)]
fn make_disposition(
    space: &str,
    actor: &str,
    input: CloseActionInput,
    target: &elephant_types::records::Assertion,
    dependencies: &[CanonicalRecord],
    dependency_fingerprints: BTreeMap<RecordId, String>,
    fingerprint: &str,
    legacy_join: Option<&LegacyPolicyJoin>,
    change: Option<(bool, &str)>,
) -> StorageResult<(String, ActionDisposition, AuditLog)> {
    let commit_id = transition_id(space, &input.action_id, change.map(|(_, p)| p));
    let audit_id = RecordId::new(
        TableName::AuditLog,
        uuid::Uuid::new_v5(
            &uuid::Uuid::NAMESPACE_OID,
            format!("action-disposition-audit:{commit_id}").as_bytes(),
        ),
    );
    let now = Utc::now();
    let mut result = ActionDisposition {
        previous_disposition: change.map(|(_, p)| p.to_owned()),
        version: if change.is_some() { 2 } else { 1 },
        state: if change.is_some_and(|(withdraw, _)| withdraw) {
            "withdrawn_by_owner"
        } else {
            "closed_by_owner"
        }
        .into(),
        action_id: input.action_id.clone(),
        subject_entity: input.subject_entity.clone(),
        reason: input.reason,
        effective_at: input.effective_at,
        recorded_at: now,
        actor: actor.into(),
        owner_statement: input.owner_statement,
        audit_id: audit_id.clone(),
        audit_fingerprint: String::new(),
        request_fingerprint: fingerprint.to_owned(),
        dependency_fingerprints,
    };
    let mut base = BaseFields::new(audit_id, space.into(), actor.into());
    base.created_at = now;
    base.updated_at = now;
    base.security
        .policy_id
        .clone_from(&target.base.security.policy_id);
    // This new audit is authored now. Original extractor/work-run metadata
    // stays on the original claim; every causal input restriction/source is
    // inherited so owner-evidence erasure also reaches the new receipt/audit.
    for dependency in dependencies {
        inherit_closure_envelope(&mut base, dependency.base(), legacy_join)?;
    }
    let audit = AuditLog {
        base,
        action: AuditAction::Update,
        actor: actor.into(),
        record: target.base.id.clone(),
        before: None,
        after: None,
        timestamp: now,
        reason: Some(format!("owner-action-disposition:{commit_id}")),
    };
    result.audit_fingerprint = source_support_fingerprint(&audit)?;
    Ok((commit_id, result, audit))
}

/// The ordinary join, except that a declared legacy baseline meeting the
/// declared domain is first read as the declared envelope. Only security is
/// lifted; subjects and sources still join, so nothing is ever dropped.
fn inherit_closure_envelope(
    output: &mut BaseFields,
    input: &BaseFields,
    legacy_join: Option<&LegacyPolicyJoin>,
) -> StorageResult<()> {
    // A lifted row from another space is still refused by the ordinary join.
    let Some(join) = legacy_join else {
        return crate::public_mutation::inherit_public_envelope(output, input);
    };
    let lifted_output = join.lifts(&output.security, &input.security);
    let lifted_input = !lifted_output && join.lifts(&input.security, &output.security);
    if lifted_output || lifted_input {
        tracing::info!(
            output = %output.id,
            input = %input.id,
            from = %join.from,
            into = %join.into.policy_id,
            "owner closure read a declared legacy baseline inside another policy domain"
        );
    }
    if lifted_output {
        output.security = join.into.clone();
    } else if lifted_input {
        let mut lifted = input.clone();
        lifted.security = join.into.clone();
        return crate::public_mutation::inherit_public_envelope(output, &lifted);
    }
    crate::public_mutation::inherit_public_envelope(output, input)
}

fn verify_original_plan(
    space: &str,
    receipt: &crate::canonical_commit::CanonicalCommitReceipt,
    result: &ActionDisposition,
    epoch: Option<&String>,
    dependencies: Vec<CanonicalRecord>,
    audit: AuditLog,
) -> StorageResult<()> {
    let request = CanonicalCommit {
        space_id: space.into(),
        commit_id: receipt.commit_id.clone(),
        input_fingerprint: result.request_fingerprint.clone(),
        publication: None,
        maintenance: Some(CanonicalMaintenanceContext {
            origin: CanonicalMaintenanceOrigin::IndependentMutation,
            attempt: None,
            sources: receipt.maintenance_authority.clone(),
        }),
        finalization: None,
        replay_output: Some(
            serde_json::to_value(result).map_err(|_| integrity("action disposition encoding"))?,
        ),
        plan: CanonicalPlan {
            observed_epoch: epoch
                .cloned()
                .ok_or_else(|| conflict("action epoch absent"))?,
            dependencies,
            effects: vec![CanonicalEffect {
                before: None,
                after: Some(CanonicalRecord::AuditLog(Box::new(audit))),
            }],
            extension_effects: vec![],
            outbox: vec![],
            ..CanonicalPlan::default()
        },
    };
    if crate::canonical_commit::canonical_plan_fingerprint(&request)? != receipt.plan_fingerprint
        || crate::canonical_commit::causal_source_ids(&request) != receipt.source_ids
        || receipt.source_id.is_some()
        || receipt.source_revision.is_some()
    {
        return Err(integrity("action disposition original plan differs"));
    }
    Ok(())
}

fn request_fingerprint(
    space: &str,
    actor: &str,
    input: &CloseActionInput,
) -> StorageResult<String> {
    source_support_fingerprint(
        &serde_json::json!({"version":1,"space":space,"actor":actor,"input":input}),
    )
}
fn transition_fingerprint(
    space: &str,
    actor: &str,
    input: &CloseActionInput,
    change: Option<(bool, &str)>,
) -> StorageResult<String> {
    match change {
        None => request_fingerprint(space, actor, input),
        Some((withdraw, previous)) => source_support_fingerprint(
            &serde_json::json!({"version":2,"space":space,"actor":actor,"input":input,"withdraw":withdraw,"previous":previous}),
        ),
    }
}
fn transition_id(space: &str, action: &RecordId, previous: Option<&str>) -> String {
    previous.map_or_else(
        || commit_id(space, action),
        |p| stable_key(&["owner-action-successor-v2", space, &action.to_string(), p]),
    )
}
fn commit_id(space: &str, action: &RecordId) -> String {
    stable_key(&["owner-action-disposition-v1", space, &action.to_string()])
}

#[cfg(test)]
#[path = "action_disposition_tests.rs"]
mod tests;

/// Current scope needed to expose a disposition's dependency/reason.
#[must_use]
pub const fn dependency_scope(table: TableName) -> &'static str {
    match table {
        TableName::Doc | TableName::DocRevision | TableName::DocNode => "read:doc:raw",
        TableName::Source => "read:source",
        TableName::Entity => "read:entity",
        _ => "read:assertion",
    }
}
