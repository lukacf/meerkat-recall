//! ABAC authorization helpers for MCP tool handlers.
//!
//! This module provides record-level authorization utilities (ABAC) for MCP tools.

use std::collections::HashSet;

use elephant_policy::{
    AbacEngine, AccessDecision, Principal as AbacPrincipal, RecordAttributes, RecordView,
};
use elephant_types::records::base::{Security, SubjectsState};
use elephant_types::records::HasSecurity;

/// ABAC authorization service.
#[derive(Debug, Clone)]
pub struct AuthzService {
    engine: AbacEngine,
    skip_auth: bool,
}

impl Default for AuthzService {
    fn default() -> Self {
        Self::new()
    }
}

impl AuthzService {
    /// Creates a new authorization service.
    #[must_use]
    pub fn new() -> Self {
        Self {
            engine: AbacEngine::new(),
            skip_auth: false,
        }
    }

    /// Creates a new authorization service with optional bypass (dev mode).
    #[must_use]
    pub fn new_with_skip_auth(skip_auth: bool) -> Self {
        Self {
            engine: AbacEngine::new(),
            skip_auth,
        }
    }

    /// Returns whether authz is bypassed for development mode.
    #[must_use]
    pub const fn is_skip_auth(&self) -> bool {
        self.skip_auth
    }

    /// Evaluates access for a principal against record attributes.
    ///
    /// # Errors
    ///
    /// Returns an error string if access is denied.
    pub fn evaluate(
        &self,
        principal: &AbacPrincipal,
        record: &RecordAttributes,
        required_scope: &str,
    ) -> Result<(), String> {
        self.evaluate_view(principal, record.view(), required_scope)
    }

    /// [`Self::evaluate`] over a borrowed record; the principal is borrowed
    /// as well, never copied per evaluation.
    ///
    /// # Errors
    ///
    /// Returns an error string if access is denied.
    pub fn evaluate_view(
        &self,
        principal: &AbacPrincipal,
        record: RecordView<'_>,
        required_scope: &str,
    ) -> Result<(), String> {
        if self.skip_auth {
            return Ok(());
        }
        match self.engine.evaluate_view(
            principal.view(),
            scope_granted(&principal.scopes, required_scope),
            record,
            required_scope,
        ) {
            AccessDecision::Allow => Ok(()),
            AccessDecision::Deny(reason) => Err(reason),
        }
    }

    /// Returns record attributes for a record.
    #[must_use]
    pub fn record_attributes_from_record(&self, record: &impl HasSecurity) -> RecordAttributes {
        RecordAttributes {
            space_id: record.space_id().to_string(),
            security: record.security().clone(),
            subjects: record.subjects(),
            subjects_state: record.subjects_state(),
        }
    }

    /// Generic record read authorization.
    ///
    /// # Errors
    ///
    /// Returns an error string if access is denied.
    pub fn authorize_record_read(
        &self,
        principal: &AbacPrincipal,
        record: &impl HasSecurity,
        required_scope: &str,
    ) -> Result<(), String> {
        let subjects = record.subjects();
        self.evaluate_view(
            principal,
            RecordView {
                space_id: record.space_id(),
                security: record.security(),
                subjects: &subjects,
                subjects_state: record.subjects_state(),
            },
            required_scope,
        )
    }

    /// Generic record write authorization.
    ///
    /// # Errors
    ///
    /// Returns an error string if access is denied.
    pub fn authorize_record_write(
        &self,
        principal: &AbacPrincipal,
        record: &impl HasSecurity,
        required_scope: &str,
    ) -> Result<(), String> {
        self.authorize_record_read(principal, record, required_scope)
    }

    /// Generic record list filtering.
    #[must_use]
    pub fn filter_records<T: HasSecurity>(
        &self,
        principal: &AbacPrincipal,
        records: Vec<T>,
        required_scope: &str,
    ) -> Vec<T> {
        records
            .into_iter()
            .filter(|r| {
                self.authorize_record_read(principal, r, required_scope)
                    .is_ok()
            })
            .collect()
    }

    /// Creates record attributes for a preflight authorization check.
    ///
    /// This is used for operations that do not reference a specific record yet (e.g. search).
    #[must_use]
    pub fn preflight_record(space_id: &str, policy_id: &str) -> RecordAttributes {
        RecordAttributes {
            space_id: space_id.to_string(),
            security: Security {
                policy_id: policy_id.to_string(),
                level: 0,
                labels: Vec::new(),
                handling: Vec::new(),
            },
            subjects: Vec::new(),
            subjects_state: SubjectsState::Complete,
        }
    }
}

/// Whether `required_scope` is granted by `scopes` under the backward
/// compatible aliases, without building the aliased set: `read:doc` and
/// `read:doc:metadata` imply each other, `read:doc:raw` implies both,
/// `read:source:raw` implies `read:source`, and `*` grants any scope.
/// Event/timeline tools use explicit `read:event` / `write:event` scopes.
fn scope_granted(scopes: &HashSet<String>, required_scope: &str) -> bool {
    let has = |scope: &str| scopes.contains(scope);
    has("*")
        || has(required_scope)
        || match required_scope {
            "read:doc" | "read:doc:metadata" => {
                has("read:doc") || has("read:doc:metadata") || has("read:doc:raw")
            }
            "read:source" => has("read:source:raw"),
            _ => false,
        }
}

/// Authorize a scope using a preflight record for the caller's current space.
///
/// This is used when a tool needs scope-based authorization but there is no
/// concrete `HasSecurity` record shape available for the target object.
///
/// # Errors
///
/// Returns an error string if the caller has no space or the scope is denied.
pub fn authorize_preflight_scope(
    authz: &AuthzService,
    principal: &AbacPrincipal,
    required_scope: &str,
) -> Result<(), String> {
    let space_id = &principal.space_id;
    if space_id.is_empty() {
        return Err("Access denied: missing space_id".to_string());
    }

    let policy_id = principal
        .clearances
        .first()
        .map_or("default", |clearance| clearance.policy_id.as_str());
    let record = AuthzService::preflight_record(space_id, policy_id);
    authz
        .evaluate(principal, &record, required_scope)
        .map_err(|reason| format!("Access denied: {reason}"))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::too_many_lines)]
    use super::*;
    use elephant_policy::Clearance;

    /// The aliased set the evaluation used to build for every record.
    fn normalized(mut scopes: HashSet<String>, required_scope: &str) -> HashSet<String> {
        if scopes.contains("read:doc") {
            scopes.insert("read:doc:metadata".to_string());
        }
        if scopes.contains("read:doc:metadata") {
            scopes.insert("read:doc".to_string());
        }
        if scopes.contains("read:doc:raw") {
            scopes.insert("read:doc:metadata".to_string());
            scopes.insert("read:doc".to_string());
        }
        if scopes.contains("read:source:raw") {
            scopes.insert("read:source".to_string());
        }
        if scopes.contains("*") {
            scopes.insert(required_scope.to_string());
        }
        scopes
    }

    /// The evaluation as it was: copy the principal, alias its scopes and
    /// add the required scope for a wildcard token, then run the engine.
    fn reference_evaluate(
        principal: &AbacPrincipal,
        record: &RecordAttributes,
        scope: &str,
    ) -> Result<(), String> {
        let mut principal = principal.clone();
        principal.scopes = normalized(principal.scopes, scope);
        match AbacEngine::new().evaluate(&principal, record, scope) {
            AccessDecision::Allow => Ok(()),
            AccessDecision::Deny(reason) => Err(reason),
        }
    }

    fn clearance(policy: &str, level: i32, labels: &[&str], handling: &[&str]) -> Clearance {
        Clearance {
            policy_id: policy.into(),
            max_level: level,
            labels: labels.iter().map(|l| (*l).to_string()).collect(),
            handling_allow: handling.iter().map(|h| (*h).to_string()).collect(),
        }
    }

    /// Borrowed evaluation decides exactly as the copying one did, with the
    /// same denial text.
    #[test]
    fn borrowed_evaluation_equals_the_copying_evaluation() {
        use elephant_types::records::Entity;
        use elephant_types::{Link, RecordId, TableName};
        let s1 = RecordId::new_v4(TableName::Entity);
        let authz = AuthzService::new();
        let scope_sets: [&[&str]; 6] = [
            &["read:entity"],
            &["*"],
            &["read:doc"],
            &[],
            &["read:doc:raw"],
            &["read:source:raw", "read:doc:metadata"],
        ];
        let clearance_sets = [
            vec![],
            vec![
                clearance("default", 1, &["a"], &[]),
                clearance("default", 3, &["a", "b"], &["handling:subjectless_ok"]),
            ],
            vec![clearance(
                "tenant_policy_v1",
                2,
                &["a", "b"],
                &["handling:trusted_context"],
            )],
        ];
        let mut compared = 0usize;
        for scopes in scope_sets {
            for clearances in &clearance_sets {
                for allowlist in [
                    None,
                    Some(HashSet::new()),
                    Some(HashSet::from([s1.clone()])),
                ] {
                    let principal = AbacPrincipal {
                        space_id: "home".into(),
                        scopes: scopes.iter().map(|s| (*s).to_string()).collect(),
                        clearances: clearances.clone(),
                        subject_allowlist: allowlist,
                        purpose: HashSet::new(),
                    };
                    for policy in ["default", "tenant_policy_v1", "other"] {
                        for level in [0, 2, 3] {
                            for labels in [&[][..], &["a"], &["a", "b"], &["c"]] {
                                for handling in [&[][..], &["handling:subjectless_ok"]] {
                                    for (space, subjects, state) in [
                                        (
                                            "home",
                                            Vec::<Link<Entity>>::new(),
                                            SubjectsState::Complete,
                                        ),
                                        (
                                            "home",
                                            vec![Link::new(s1.clone())],
                                            SubjectsState::Unknown,
                                        ),
                                        ("away", vec![], SubjectsState::Complete),
                                    ] {
                                        let record = RecordAttributes {
                                            space_id: space.into(),
                                            security: Security {
                                                policy_id: policy.into(),
                                                level,
                                                labels: labels
                                                    .iter()
                                                    .map(|l| (*l).to_string())
                                                    .collect(),
                                                handling: handling
                                                    .iter()
                                                    .map(|h| (*h).to_string())
                                                    .collect(),
                                            },
                                            subjects,
                                            subjects_state: state,
                                        };
                                        for scope in [
                                            "read:entity",
                                            "read:doc",
                                            "read:doc:metadata",
                                            "read:source",
                                            "read:event",
                                        ] {
                                            assert_eq!(
                                                authz.evaluate(&principal, &record, scope),
                                                reference_evaluate(&principal, &record, scope),
                                                "{principal:?} {record:?} {scope}"
                                            );
                                            compared += 1;
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        assert!(compared > 10_000, "{compared}");
    }

    /// Cost of one record evaluation with a 685-label clearance, copying
    /// versus borrowed (run with `--ignored`, release).
    #[test]
    #[ignore = "timing measurement; run explicitly"]
    fn bench_evaluation_with_a_685_label_clearance() {
        let principal = AbacPrincipal {
            space_id: "home".into(),
            scopes: HashSet::from(["read:assertion".to_string(), "read:entity".to_string()]),
            clearances: vec![Clearance {
                policy_id: "default".into(),
                max_level: 3,
                labels: (0..685).map(|i| format!("label-{i:04}")).collect(),
                handling_allow: HashSet::new(),
            }],
            subject_allowlist: None,
            purpose: HashSet::new(),
        };
        let record = RecordAttributes {
            space_id: "home".into(),
            security: Security {
                policy_id: "default".into(),
                level: 1,
                labels: vec![
                    "label-0007".into(),
                    "label-0300".into(),
                    "label-0684".into(),
                ],
                handling: vec![],
            },
            subjects: vec![],
            subjects_state: SubjectsState::Complete,
        };
        let authz = AuthzService::new();
        let n = 20_000u32;
        let started = std::time::Instant::now();
        for _ in 0..n {
            assert!(reference_evaluate(&principal, &record, "read:assertion").is_ok());
        }
        let copying = started.elapsed() / n;
        let started = std::time::Instant::now();
        for _ in 0..n {
            assert!(authz
                .evaluate(&principal, &record, "read:assertion")
                .is_ok());
        }
        let borrowed = started.elapsed() / n;
        println!(
            "BENCH mcp 685 labels: copying {copying:?}/eval, borrowed {borrowed:?}/eval (n={n})"
        );
    }

    #[test]
    fn scope_membership_equals_the_aliased_set_for_every_combination() {
        let universe = [
            "read:doc",
            "read:doc:metadata",
            "read:doc:raw",
            "read:source",
            "read:source:raw",
            "read:entity",
            "*",
        ];
        let required = [
            &universe[..],
            &["read:assertion", "write:doc", "read:event"],
        ]
        .concat();
        for mask in 0_u32..(1 << universe.len()) {
            let scopes: HashSet<String> = universe
                .iter()
                .enumerate()
                .filter(|(i, _)| mask & (1 << i) != 0)
                .map(|(_, scope)| (*scope).to_string())
                .collect();
            for scope in &required {
                assert_eq!(
                    scope_granted(&scopes, scope),
                    normalized(scopes.clone(), scope).contains(*scope),
                    "{scopes:?} {scope}"
                );
            }
        }
    }
}
