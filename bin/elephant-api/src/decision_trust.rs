//! Operator bindings of exact subjects to human identities for the two-entity
//! decision routes. A service grant alone never identifies its holder as human.

use crate::auth::AuthConfig;
use axum::extract::{MatchedPath, Request};
use elephant_auth::{ExactId, IssuerMapping, IssuerMappings, PrincipalKind, VerifiedCallerContext};
use serde::Deserialize;
use std::{
    collections::BTreeSet,
    sync::{Arc, OnceLock},
};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HumanDecisionTrust {
    issuer: ExactId,
    audience: ExactId,
    trust_domain: ExactId,
    human_subjects: BTreeSet<ExactId>,
}

impl HumanDecisionTrust {
    pub(crate) fn validate(&self, auth: &AuthConfig) -> anyhow::Result<()> {
        anyhow::ensure!(
            !auth.skip_auth
                && auth.issuer.as_deref() == Some(self.issuer.as_str())
                && auth.audience.as_deref() == Some(self.audience.as_str())
                && !self.human_subjects.is_empty(),
            "Protected identity requires matching JWT_ISSUER and JWT_AUDIENCE, authentication, and named human subjects"
        );
        Ok(())
    }

    pub(crate) fn for_request(
        request: &Request,
        caller: &VerifiedCallerContext,
    ) -> Option<IssuerMappings> {
        if caller.mapped_identity().is_some()
            || !matches!(
                request.extensions().get::<MatchedPath>()?.as_str(),
                "/v1/identity/decisions/{left}/{right}"
                    | "/v1/identity/decisions/{left}/{right}/withdraw"
            )
        {
            return None;
        }
        let trust = request.extensions().get::<Arc<Self>>()?;
        let subject = ExactId::new(caller.claims().sub.clone()).ok()?;
        if !trust.human_subjects.contains(&subject) {
            return None;
        }
        // Exactly one mapping with validated exact identifiers.
        IssuerMappings::new([IssuerMapping {
            trust_domain: trust.trust_domain.clone(),
            issuer: trust.issuer.clone(),
            audience: trust.audience.clone(),
            legacy_kind: PrincipalKind::Human,
        }])
        .ok()
    }
}

pub fn configured(auth: &AuthConfig) -> anyhow::Result<Option<Arc<HumanDecisionTrust>>> {
    static TRUST: OnceLock<Result<Option<Arc<HumanDecisionTrust>>, String>> = OnceLock::new();
    let trust = TRUST
        .get_or_init(|| {
            let Some(path) = std::env::var_os("RECALL_IDENTITY_DECISION_HUMANS_FILE") else {
                return Ok(None);
            };
            let bytes = std::fs::read(path).map_err(|error| {
                format!("Cannot read RECALL_IDENTITY_DECISION_HUMANS_FILE: {error}")
            })?;
            serde_json::from_slice(&bytes)
                .map(Arc::new)
                .map(Some)
                .map_err(|error| format!("Invalid RECALL_IDENTITY_DECISION_HUMANS_FILE: {error}"))
        })
        .as_ref()
        .map_err(anyhow::Error::msg)?;
    if let Some(trust) = trust {
        trust.validate(auth)?;
    }
    Ok(trust.clone())
}
