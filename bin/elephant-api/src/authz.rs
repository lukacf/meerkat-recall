//! ABAC authorization layer for request-level access control.
//!
//! This module bridges the JWT authentication layer with the ABAC policy engine,
//! providing record-level access control for API endpoints.

use std::collections::HashSet;
use std::sync::Arc;

use axum::{
    body::Body,
    extract::Request,
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use elephant_policy::{
    AbacEngine, AccessDecision, Principal as AbacPrincipal, RecordAttributes, RecordView,
};
use elephant_types::records::base::{Security, SubjectsState};
use elephant_types::records::{Entity, HasSecurity};
use elephant_types::Link;
use serde::Serialize;

use crate::auth::Principal as AuthPrincipal;

/// Authorization error response.
#[derive(Debug, Clone, Serialize)]
pub struct AuthzError {
    /// Error code.
    pub code: String,
    /// Error message.
    pub message: String,
}

impl IntoResponse for AuthzError {
    fn into_response(self) -> Response {
        (StatusCode::FORBIDDEN, Json(self)).into_response()
    }
}

impl AuthzError {
    /// Creates an access denied error.
    #[must_use]
    pub fn access_denied(reason: &str) -> Self {
        Self {
            code: "ACCESS_DENIED".to_string(),
            message: format!("Access denied: {reason}"),
        }
    }
}

/// An authenticated principal projected once for one request.
///
/// Contains the operation scopes and ordered (explicit or legacy) clearances,
/// subject allowlist and purposes, as [`AuthzService::evaluate`] would project them for every
/// evaluation. Built from the request's principal and never shared across
/// requests; it holds no decision.
#[derive(Debug, Clone)]
pub struct PreparedPrincipal {
    bypass_abac: bool,
    wildcard: bool,
    principal: AbacPrincipal,
}

/// ABAC authorization service.
#[derive(Debug, Clone)]
pub struct AuthzService {
    /// The ABAC evaluation engine.
    engine: AbacEngine,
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
        }
    }

    /// Creates an authorization service with required purposes.
    #[must_use]
    #[allow(dead_code)]
    pub fn with_purposes(purposes: HashSet<String>) -> Self {
        Self {
            engine: AbacEngine::new().with_required_purposes(purposes),
        }
    }

    /// Converts an auth principal to an ABAC principal.
    ///
    /// This maps JWT claims to the ABAC principal structure.
    #[must_use]
    #[allow(clippy::unused_self)]
    pub fn to_abac_principal(&self, auth_principal: &AuthPrincipal) -> AbacPrincipal {
        let scopes = elephant_auth::projection::operation_scopes(&auth_principal.scopes);
        let clearances = elephant_auth::projection::clearances(
            &auth_principal.clearances,
            auth_principal.security_level,
            &auth_principal.security_labels,
        );

        // An absent allowlist is unrestricted; an explicit empty allowlist is
        // still an attenuation and must retain its restriction.
        let subject_allowlist = auth_principal
            .subject_allowlist
            .as_ref()
            .map(|subjects| subjects.iter().cloned().collect());

        let purpose: HashSet<String> = auth_principal.purpose.iter().cloned().collect();

        AbacPrincipal {
            space_id: auth_principal.space_id.clone().unwrap_or_default(),
            scopes,
            clearances,
            subject_allowlist,
            purpose,
        }
    }

    /// Creates record attributes from a security block and space ID.
    #[must_use]
    #[allow(dead_code)]
    pub fn record_attributes(
        space_id: &str,
        security: &Security,
        subjects: Vec<Link<Entity>>,
        subjects_state: SubjectsState,
    ) -> RecordAttributes {
        RecordAttributes {
            space_id: space_id.to_string(),
            security: security.clone(),
            subjects,
            subjects_state,
        }
    }

    /// Creates record attributes from any object implementing `HasSecurity`.
    #[must_use]
    #[allow(clippy::unused_self)]
    pub fn record_attributes_from_generic(&self, record: &impl HasSecurity) -> RecordAttributes {
        RecordAttributes {
            space_id: record.space_id().to_string(),
            security: record.security().clone(),
            subjects: record.subjects(),
            subjects_state: record.subjects_state(),
        }
    }

    /// Projects `auth_principal` once for a request (see [`PreparedPrincipal`]).
    #[must_use]
    pub fn prepare(&self, auth_principal: &AuthPrincipal) -> PreparedPrincipal {
        PreparedPrincipal {
            bypass_abac: auth_principal.bypass_abac,
            wildcard: auth_principal.scopes.iter().any(|s| s == "*"),
            principal: self.to_abac_principal(auth_principal),
        }
    }

    /// Evaluates access for a principal against record attributes.
    ///
    /// # Errors
    ///
    /// Returns an `AuthzError` if access is denied.
    pub fn evaluate(
        &self,
        auth_principal: &AuthPrincipal,
        record: &RecordAttributes,
        required_scope: &str,
    ) -> Result<(), AuthzError> {
        if auth_principal.bypass_abac {
            return Ok(());
        }
        self.evaluate_prepared(&self.prepare(auth_principal), record.view(), required_scope)
    }

    /// [`Self::evaluate`] for a principal prepared once for the request: the
    /// same bypass, wildcard scope, projection and engine rules, without
    /// copying the principal or the record.
    ///
    /// # Errors
    ///
    /// Returns an `AuthzError` if access is denied.
    pub fn evaluate_prepared(
        &self,
        prepared: &PreparedPrincipal,
        record: RecordView<'_>,
        required_scope: &str,
    ) -> Result<(), AuthzError> {
        if prepared.bypass_abac {
            return Ok(());
        }
        // A wildcard token is granted the required scope, as if it were added.
        let scope_granted = prepared.wildcard || prepared.principal.scopes.contains(required_scope);
        let decision = self.engine.evaluate_view(
            prepared.principal.view(),
            scope_granted,
            record,
            required_scope,
        );

        match decision {
            AccessDecision::Allow => Ok(()),
            AccessDecision::Deny(reason) => Err(AuthzError::access_denied(&reason)),
        }
    }

    /// [`Self::authorize_record_read`] for a prepared principal.
    ///
    /// # Errors
    ///
    /// Returns an `AuthzError` if access is denied.
    pub fn authorize_prepared_read(
        &self,
        prepared: &PreparedPrincipal,
        record: &impl HasSecurity,
        required_scope: &str,
    ) -> Result<(), AuthzError> {
        let subjects = record.subjects();
        self.evaluate_prepared(
            prepared,
            RecordView {
                space_id: record.space_id(),
                security: record.security(),
                subjects: &subjects,
                subjects_state: record.subjects_state(),
            },
            required_scope,
        )
    }

    /// Generic record read authorization.
    ///
    /// # Errors
    ///
    /// Returns an `AuthzError` if access is denied.
    pub fn authorize_record_read(
        &self,
        auth_principal: &AuthPrincipal,
        record: &impl HasSecurity,
        required_scope: &str,
    ) -> Result<(), AuthzError> {
        if auth_principal.bypass_abac {
            return Ok(());
        }
        self.authorize_prepared_read(&self.prepare(auth_principal), record, required_scope)
    }

    /// Generic record write authorization.
    ///
    /// # Errors
    ///
    /// Returns an `AuthzError` if access is denied.
    pub fn authorize_record_write(
        &self,
        auth_principal: &AuthPrincipal,
        record: &impl HasSecurity,
        required_scope: &str,
    ) -> Result<(), AuthzError> {
        if auth_principal.bypass_abac {
            return Ok(());
        }
        self.authorize_prepared_read(&self.prepare(auth_principal), record, required_scope)
    }

    /// Checks operation and tenant authority before looking up an administrative
    /// record. Record clearance and subject checks are still required afterward.
    ///
    /// # Errors
    ///
    /// Returns an error when the scope or target space is not granted.
    #[allow(clippy::unused_self)]
    pub fn authorize_space_scope(
        &self,
        principal: &AuthPrincipal,
        space_id: &str,
        scope: &str,
    ) -> Result<(), AuthzError> {
        if principal.bypass_abac {
            return Ok(());
        }
        if space_id.is_empty() || principal.space_id.as_deref() != Some(space_id) {
            return Err(AuthzError::access_denied("space_id mismatch"));
        }
        if !principal
            .scopes
            .iter()
            .any(|value| value == scope || value == "*")
        {
            return Err(AuthzError::access_denied("missing operation scope"));
        }
        Ok(())
    }

    /// Generic record list filtering.
    #[must_use]
    pub fn filter_records<T: HasSecurity>(
        &self,
        auth_principal: &AuthPrincipal,
        records: Vec<T>,
        required_scope: &str,
    ) -> Vec<T> {
        let prepared = self.prepare(auth_principal);
        records
            .into_iter()
            .filter(|r| {
                self.authorize_prepared_read(&prepared, r, required_scope)
                    .is_ok()
            })
            .collect()
    }
}

/// Shared authorization state.
pub type AuthzState = Arc<AuthzService>;

/// Extracts the auth principal from the request.
///
/// Returns None if not authenticated.
#[allow(dead_code)]
pub fn extract_auth_principal(request: &Request<Body>) -> Option<&AuthPrincipal> {
    request.extensions().get::<AuthPrincipal>()
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::unwrap_used,
        clippy::mixed_attributes_style,
        clippy::similar_names,
        clippy::type_complexity,
        clippy::float_cmp,
        clippy::const_is_empty,
        clippy::expect_used,
        clippy::panic,
        unused_imports,
        dead_code,
        clippy::too_many_lines,
        clippy::cognitive_complexity
    )]
    use super::*;
    use elephant_policy::Clearance;
    use elephant_types::ids::TableName;
    use elephant_types::records::base::{BaseFields, Provenance};
    use elephant_types::records::entity::EntityType;
    use elephant_types::RecordId;

    fn create_test_auth_principal() -> AuthPrincipal {
        AuthPrincipal {
            subject: "test-user".to_string(),
            space_id: Some("test_space".to_string()),
            scopes: vec!["read:entity".to_string(), "write:entity".to_string()],
            security_level: 2,
            security_labels: vec!["comp:alerts".to_string()],
            ..AuthPrincipal::default()
        }
    }

    fn create_test_entity(level: i32, labels: Vec<String>) -> Entity {
        let id = RecordId::new_v4(TableName::Entity);
        let mut base = BaseFields::new(id, "test_space".to_string(), "test_agent".to_string());
        base.security = Security {
            policy_id: "tenant_policy_v1".to_string(),
            level,
            labels,
            handling: vec![],
        };
        base.provenance = Provenance::default();
        base.subjects_state = SubjectsState::Unknown;

        Entity::new(base, EntityType::new("person"), "Test Entity".to_string())
    }

    /// The evaluation as it was before principals were prepared: project
    /// the principal for every record, add the required scope for a wildcard
    /// token, then run the engine.
    fn reference_evaluate(
        service: &AuthzService,
        auth: &AuthPrincipal,
        record: &RecordAttributes,
        scope: &str,
    ) -> Result<(), String> {
        if auth.bypass_abac {
            return Ok(());
        }
        let mut principal = service.to_abac_principal(auth);
        if auth.scopes.iter().any(|s| s == "*") {
            principal.scopes.insert(scope.to_string());
        }
        match service.engine.evaluate(&principal, record, scope) {
            AccessDecision::Allow => Ok(()),
            AccessDecision::Deny(reason) => Err(AuthzError::access_denied(&reason).message),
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

    /// Prepared evaluation decides exactly as the per-record projection did,
    /// with the same denial text, across legacy and explicit (ordered,
    /// duplicated) clearances, wildcard and aliased scopes, bypass, subject
    /// allowlists, purposes and record attributes.
    #[test]
    fn prepared_evaluation_equals_per_record_projection() {
        let s1 = RecordId::new_v4(TableName::Entity);
        let s2 = RecordId::new_v4(TableName::Entity);
        let services = [
            AuthzService::new(),
            AuthzService::with_purposes(HashSet::from(["care".to_string()])),
        ];
        let scope_sets: [&[&str]; 6] = [
            &["read:entity"],
            &["*"],
            &["read:doc"],
            &[],
            &["read:doc:raw", "read:timeline"],
            &["write:entity", "read:source:raw"],
        ];
        let clearance_sets: Vec<Vec<Clearance>> = vec![
            vec![],
            vec![
                clearance("default", 1, &["a"], &[]),
                clearance("default", 3, &["a", "b"], &["handling:subjectless_ok"]),
            ],
            vec![clearance(
                "tenant_policy_v1",
                2,
                &["a", "b", "c"],
                &["handling:trusted_context"],
            )],
        ];
        let allowlists = [None, Some(vec![]), Some(vec![s1.clone()])];
        let mut principals = Vec::new();
        for scopes in scope_sets {
            for clearances in &clearance_sets {
                for allowlist in &allowlists {
                    for (purpose, bypass) in [
                        (vec![], false),
                        (vec!["care".into()], false),
                        (vec![], true),
                    ] {
                        for (level, labels) in [(0, vec![]), (2, vec!["a".to_string(), "b".into()])]
                        {
                            principals.push(AuthPrincipal {
                                subject: "caller".into(),
                                space_id: Some("test_space".into()),
                                scopes: scopes.iter().map(|s| (*s).to_string()).collect(),
                                security_level: level,
                                security_labels: labels,
                                clearances: clearances.clone(),
                                subject_allowlist: allowlist.clone(),
                                purpose: purpose.clone(),
                                bypass_abac: bypass,
                                ..AuthPrincipal::default()
                            });
                        }
                    }
                }
            }
        }
        let mut records = Vec::new();
        for space in ["test_space", "other_space"] {
            for policy in ["default", "tenant_policy_v1", "unknown"] {
                for level in [0, 2, 3] {
                    for labels in [&[][..], &["a"], &["a", "b"], &["c"]] {
                        for handling in [
                            &[][..],
                            &["handling:trusted_context"],
                            &["handling:subjectless_ok"],
                        ] {
                            for (subjects, state) in [
                                (vec![], SubjectsState::Complete),
                                (vec![Link::new(s1.clone())], SubjectsState::Complete),
                                (vec![Link::new(s2.clone())], SubjectsState::Unknown),
                            ] {
                                records.push(RecordAttributes {
                                    space_id: space.into(),
                                    security: Security {
                                        policy_id: policy.into(),
                                        level,
                                        labels: labels.iter().map(|l| (*l).to_string()).collect(),
                                        handling: handling
                                            .iter()
                                            .map(|h| (*h).to_string())
                                            .collect(),
                                    },
                                    subjects,
                                    subjects_state: state,
                                });
                            }
                        }
                    }
                }
            }
        }
        let mut compared = 0usize;
        for service in &services {
            for principal in &principals {
                let prepared = service.prepare(principal);
                for record in &records {
                    for scope in [
                        "read:entity",
                        "read:doc:metadata",
                        "read:event",
                        "write:entity",
                    ] {
                        let expected = reference_evaluate(service, principal, record, scope);
                        let prepared_result = service
                            .evaluate_prepared(&prepared, record.view(), scope)
                            .map_err(|e| e.message);
                        let direct = service
                            .evaluate(principal, record, scope)
                            .map_err(|e| e.message);
                        assert_eq!(
                            prepared_result, expected,
                            "{principal:?} {record:?} {scope}"
                        );
                        assert_eq!(direct, expected, "{principal:?} {record:?} {scope}");
                        compared += 1;
                    }
                }
            }
        }
        assert!(compared > 100_000, "{compared}");
    }

    /// Cost of one record evaluation with a 685-label clearance, per-record
    /// projection versus a prepared principal (run with `--ignored`, release).
    #[test]
    #[ignore = "timing measurement; run explicitly"]
    fn bench_evaluation_with_a_685_label_clearance() {
        let service = AuthzService::new();
        let labels: Vec<String> = (0..685).map(|i| format!("label-{i:04}")).collect();
        let record = RecordAttributes {
            space_id: "test_space".into(),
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
        let explicit = AuthPrincipal {
            space_id: Some("test_space".into()),
            scopes: vec!["read:assertion".into(), "read:entity".into()],
            clearances: vec![Clearance {
                policy_id: "default".into(),
                max_level: 3,
                labels: labels.iter().cloned().collect(),
                handling_allow: HashSet::new(),
            }],
            ..AuthPrincipal::default()
        };
        let legacy = AuthPrincipal {
            space_id: Some("test_space".into()),
            scopes: vec!["read:assertion".into(), "read:entity".into()],
            security_level: 3,
            security_labels: labels,
            ..AuthPrincipal::default()
        };
        let n = 20_000u32;
        for (name, principal) in [("explicit", &explicit), ("legacy", &legacy)] {
            let started = std::time::Instant::now();
            for _ in 0..n {
                assert!(reference_evaluate(&service, principal, &record, "read:assertion").is_ok());
            }
            let per_record = started.elapsed() / n;
            let started = std::time::Instant::now();
            let prepared = service.prepare(principal);
            for _ in 0..n {
                assert!(service
                    .evaluate_prepared(&prepared, record.view(), "read:assertion")
                    .is_ok());
            }
            let prepared_cost = started.elapsed() / n;
            println!(
                "BENCH rest {name} 685 labels: per-record projection {per_record:?}/eval, prepared {prepared_cost:?}/eval (prepare included, n={n})"
            );
        }
    }

    #[test]
    fn test_authz_service_creation() {
        let service = AuthzService::new();
        // Verify engine was created
        let _ = service;
    }

    #[test]
    fn test_to_abac_principal() {
        let service = AuthzService::new();
        let auth = create_test_auth_principal();
        let abac = service.to_abac_principal(&auth);

        assert_eq!(abac.space_id, "test_space");
        assert!(abac.scopes.contains("read:entity"));
        assert!(abac.scopes.contains("write:entity"));
        assert_eq!(abac.clearances.len(), 2);
        assert_eq!(abac.clearances[0].max_level, 2);
    }

    #[test]
    fn actual_api_projection_can_register_and_retain_a_standing_watch() {
        use elephant_auth::standing_watch::{attenuate_current_grant, StandingWatchAdmission};
        use elephant_auth::{Claims, LegacyVerifier};
        use elephant_types::space_grant::{intersect_scopes, SpaceGrant};
        use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};

        let now = chrono::Utc::now();
        let key = "api-standing-watch-projection-unit-test-key";
        let claims: Claims = serde_json::from_value(serde_json::json!({
            "sub": "watch-service", "iat": now.timestamp(), "exp": now.timestamp() + 3600,
            "space_id": "household", "spaces": ["household"],
            "scopes": ["read:source:raw", "write:source", "read:doc:raw", "write:doc", "read:event"],
            "security_level": 3, "security_labels": ["private"], "subject_allowlist": []
        })).unwrap();
        let token = encode(
            &Header::default(),
            &claims,
            &EncodingKey::from_secret(key.as_bytes()),
        )
        .unwrap();
        let caller = LegacyVerifier {
            secret: key,
            algorithm: Algorithm::HS256,
            issuer: None,
            audience: None,
            mappings: None,
        }
        .verify(&token)
        .unwrap();
        let grant = SpaceGrant {
            space_id: "household".into(),
            subject: claims.sub.clone(),
            generation: "original".into(),
            active: true,
            scopes: claims.scopes.iter().cloned().collect(),
            updated_by: "operator".into(),
            updated_at: now,
        };
        let mut auth = AuthPrincipal::from(claims.clone());
        auth.scopes = intersect_scopes(&claims.scopes, &grant.scopes);
        let effective = AuthzService::new().to_abac_principal(&auth);
        let admission = StandingWatchAdmission::verified(&caller, &effective, &grant).unwrap();
        let recurring =
            attenuate_current_grant(admission.principal(), &claims.sub, &grant).unwrap();
        assert_eq!(recurring.scopes, effective.scopes);
        assert_eq!(recurring.subject_allowlist, effective.subject_allowlist);
        assert_eq!(recurring.purpose, effective.purpose);
        for (current, original) in recurring.clearances.iter().zip(&effective.clearances) {
            assert_eq!(current.policy_id, original.policy_id);
            assert_eq!(current.max_level, original.max_level);
            assert_eq!(current.labels, original.labels);
            assert_eq!(current.handling_allow, original.handling_allow);
        }
        assert!(recurring.scopes.contains("read:doc:metadata"));
        assert!(recurring.scopes.contains("read:timeline"));
        assert_eq!(recurring.clearances.len(), 2);
    }

    #[test]
    fn test_subject_allowlist_preserved_through_claims_and_abac_serialization() {
        let service = AuthzService::new();
        let subject = RecordId::new_v4(TableName::Entity);
        for allowlist in [None, Some(vec![]), Some(vec![subject])] {
            let mut claims_json = serde_json::json!({
                "sub": "test-user",
                "exp": 0,
                "space_id": "test_space",
            });
            if let Some(ref subjects) = allowlist {
                claims_json["subject_allowlist"] = serde_json::to_value(subjects).unwrap();
            }
            let claims = serde_json::from_value::<crate::auth::Claims>(claims_json).unwrap();
            let auth = AuthPrincipal::from(claims);
            assert_eq!(auth.subject_allowlist, allowlist);

            let abac = service.to_abac_principal(&auth);
            let expected: Option<HashSet<RecordId>> =
                allowlist.map(|subjects| subjects.into_iter().collect());
            assert_eq!(abac.subject_allowlist, expected);

            let encoded = serde_json::to_value(&abac).unwrap();
            assert_eq!(
                encoded.get("subject_allowlist").is_some(),
                expected.is_some()
            );
            let decoded: AbacPrincipal = serde_json::from_value(encoded).unwrap();
            assert_eq!(decoded.subject_allowlist, expected);
        }
    }

    #[test]
    fn test_empty_subject_allowlist_denies_entity_reads_writes_and_lists() {
        let service = AuthzService::new();
        let entities = vec![
            create_test_entity(0, vec![]),
            create_test_entity(1, vec!["comp:alerts".to_string()]),
        ];
        for scopes in [
            vec!["read:entity".to_string(), "write:entity".to_string()],
            vec!["*".to_string()],
        ] {
            let mut auth = create_test_auth_principal();
            auth.scopes = scopes;
            for entity in &entities {
                assert!(service
                    .authorize_record_read(&auth, entity, "read:entity")
                    .is_ok());
                assert!(service
                    .authorize_record_write(&auth, entity, "write:entity")
                    .is_ok());
            }

            auth.subject_allowlist = Some(vec![]);
            for entity in &entities {
                let read_error = service
                    .authorize_record_read(&auth, entity, "read:entity")
                    .unwrap_err();
                let write_error = service
                    .authorize_record_write(&auth, entity, "write:entity")
                    .unwrap_err();
                assert!(read_error.message.contains("not in allowlist"));
                assert!(write_error.message.contains("not in allowlist"));
            }
            assert!(service
                .filter_records(&auth, entities.clone(), "read:entity")
                .is_empty());
        }
    }

    #[test]
    fn test_nonempty_subject_allowlist_limits_entity_access() {
        let service = AuthzService::new();
        let mut auth = create_test_auth_principal();
        let allowed = create_test_entity(1, vec![]);
        let denied = create_test_entity(1, vec![]);
        auth.subject_allowlist = Some(vec![allowed.base.id.clone()]);

        assert!(service
            .authorize_record_read(&auth, &allowed, "read:entity")
            .is_ok());
        assert!(service
            .authorize_record_write(&auth, &allowed, "write:entity")
            .is_ok());
        assert!(service
            .authorize_record_read(&auth, &denied, "read:entity")
            .is_err());
        assert!(service
            .authorize_record_write(&auth, &denied, "write:entity")
            .is_err());
    }

    #[test]
    fn test_empty_subject_allowlist_preserves_explicit_development_bypass() {
        let service = AuthzService::new();
        let mut auth = create_test_auth_principal();
        auth.subject_allowlist = Some(vec![]);
        auth.bypass_abac = true;
        let entity = create_test_entity(1, vec![]);

        assert!(service
            .authorize_record_read(&auth, &entity, "read:entity")
            .is_ok());
        assert!(service
            .authorize_record_write(&auth, &entity, "write:entity")
            .is_ok());
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original test oracle and fixture lifetimes intact."
    )]
    async fn test_empty_subject_allowlist_does_not_grant_wiki_management() {
        use elephant_mcp::handlers::StopManagedWikiHandler;
        use elephant_mcp::{ToolContext, ToolHandler};
        use elephant_storage::{StorageClient, WorkItemRepository};

        let service = AuthzService::new();
        let storage = StorageClient::new_embedded().await.unwrap();
        let repo = WorkItemRepository::new(storage.clone());
        let grant = repo
            .create_managed_wiki_grant("test_space", "manager")
            .await
            .unwrap();
        let handler = StopManagedWikiHandler::new(storage.clone());
        let mut auth = create_test_auth_principal();
        auth.scopes = vec!["manage:wiki".to_string()];
        auth.subject_allowlist = Some(vec![]);

        let ctx = ToolContext::new(storage.clone(), service.to_abac_principal(&auth));
        let response = handler.execute(&ctx, serde_json::json!({})).await.unwrap();
        assert_eq!(response["ok"], false);
        assert!(response["error"]
            .as_str()
            .unwrap()
            .contains("unrestricted subject scope"));
        assert!(repo
            .managed_wiki_grant_is_active("test_space", &grant)
            .await
            .unwrap());

        auth.subject_allowlist = None;
        let ctx = ToolContext::new(storage, service.to_abac_principal(&auth));
        let response = handler.execute(&ctx, serde_json::json!({})).await.unwrap();
        assert_eq!(response["ok"], true);
        assert!(!repo
            .managed_wiki_grant_is_active("test_space", &grant)
            .await
            .unwrap());
    }

    #[test]
    fn explicit_empty_subject_scope_stays_restricted() {
        let service = AuthzService::new();
        let mut auth = create_test_auth_principal();
        let entity = create_test_entity(1, vec![]);
        assert!(service
            .authorize_record_read(&auth, &entity, "read:entity")
            .is_ok());
        auth.subject_allowlist = Some(Vec::new());
        assert_eq!(
            service.to_abac_principal(&auth).subject_allowlist,
            Some(HashSet::new())
        );
        assert!(service
            .authorize_record_read(&auth, &entity, "read:entity")
            .is_err());
        auth.subject_allowlist = Some(vec![entity.base.id.clone()]);
        assert!(service
            .authorize_record_read(&auth, &entity, "read:entity")
            .is_ok());
    }

    #[test]
    fn empty_scope_preserves_subjectless_waiver_truth_table() {
        let service = AuthzService::new();
        let mut auth = create_test_auth_principal();
        auth.subject_allowlist = Some(Vec::new());
        auth.clearances = vec![Clearance {
            policy_id: "default".into(),
            max_level: 3,
            labels: HashSet::new(),
            handling_allow: HashSet::from(["handling:subjectless_ok".into()]),
        }];
        for state in [
            SubjectsState::Complete,
            SubjectsState::Partial,
            SubjectsState::Unknown,
        ] {
            for waiver in [false, true] {
                for named in [false, true] {
                    let mut record = RecordAttributes {
                        space_id: "test_space".into(),
                        security: Security {
                            policy_id: "default".into(),
                            ..Security::default()
                        },
                        subjects: Vec::new(),
                        subjects_state: state,
                    };
                    if waiver {
                        record
                            .security
                            .handling
                            .push("handling:subjectless_ok".into());
                    }
                    if named {
                        record
                            .subjects
                            .push(Link::new(RecordId::new_v4(TableName::Entity)));
                    }
                    assert_eq!(
                        service.evaluate(&auth, &record, "read:entity").is_ok(),
                        waiver && !named
                    );
                    let mut uncleared = auth.clone();
                    uncleared.clearances[0].handling_allow.clear();
                    assert!(service
                        .evaluate(&uncleared, &record, "read:entity")
                        .is_err());
                }
            }
        }
    }

    #[test]
    fn test_authorize_entity_read_allowed() {
        let service = AuthzService::new();
        let auth = create_test_auth_principal();
        let entity = create_test_entity(1, vec!["comp:alerts".to_string()]);

        let result = service.authorize_record_read(&auth, &entity, "read:entity");
        assert!(result.is_ok());
    }

    #[test]
    fn test_authorize_entity_read_denied_level() {
        let service = AuthzService::new();
        let auth = create_test_auth_principal();
        let entity = create_test_entity(5, vec![]); // Level 5 > max_level 2

        let result = service.authorize_record_read(&auth, &entity, "read:entity");
        assert!(result.is_err());
    }

    #[test]
    fn test_authorize_entity_read_denied_space() {
        let service = AuthzService::new();
        let auth = create_test_auth_principal();

        let id = RecordId::new_v4(TableName::Entity);
        let mut base = BaseFields::new(id, "other_space".to_string(), "test_agent".to_string());
        base.security = Security {
            policy_id: "tenant_policy_v1".to_string(),
            level: 1,
            labels: vec![],
            handling: vec![],
        };
        base.provenance = Provenance::default();
        base.subjects_state = SubjectsState::Unknown;

        let entity = Entity::new(base, EntityType::new("person"), "Test Entity".to_string());

        let result = service.authorize_record_read(&auth, &entity, "read:entity");
        assert!(result.is_err());
    }

    #[test]
    fn test_filter_records() {
        let service = AuthzService::new();
        let auth = create_test_auth_principal();

        let entities = vec![
            create_test_entity(1, vec![]), // Allowed (level 1)
            create_test_entity(2, vec![]), // Allowed (level 2)
            create_test_entity(5, vec![]), // Denied (level 5 > max 2)
            create_test_entity(1, vec!["comp:unknown".to_string()]), // Denied (missing label clearance)
        ];

        let filtered = service.filter_records(&auth, entities, "read:entity");
        assert_eq!(filtered.len(), 2);
    }
}
