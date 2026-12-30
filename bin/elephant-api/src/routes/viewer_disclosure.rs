//! A sealed receipt lets its original reader recheck only projected records
//! from a live inventory page. No row content or global epoch enters the token.
use super::{entities::ApiError, require_space_id};
use crate::{auth::Principal, authz::AuthzState};
use axum::{
    extract::{Path, State},
    http::StatusCode,
    Extension, Json,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use chrono::Utc;
use elephant_storage::viewer_rows::ViewerCursorKey;
use elephant_storage::{canonical_commit::CanonicalRepository, viewer_rows, StorageClient};
use elephant_types::{
    records::{
        entity::{EntityStatus, EntityType},
        Assertion, Entity,
    },
    RecordId, TableName,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

#[derive(Deserialize)]
pub(super) struct DisclosureOptions {
    #[serde(default)]
    pub(super) include_disclosure: bool,
}

pub(super) fn reader_binding<T: Serialize>(
    principal: &Principal,
    domain: &str,
    selection: &T,
) -> serde_json::Result<String> {
    fn sorted<T: Ord>(values: &[T]) -> BTreeSet<&T> {
        values.iter().collect()
    }
    let Principal {
        subject,
        space_id,
        spaces,
        scopes,
        security_level,
        security_labels,
        clearances,
        subject_allowlist,
        purpose,
        bypass_abac,
    } = principal;
    let ordered_clearances: Vec<_> = clearances
        .iter()
        .map(|grant| {
            (
                &grant.policy_id,
                grant.max_level,
                grant.labels.iter().collect::<BTreeSet<_>>(),
                grant.handling_allow.iter().collect::<BTreeSet<_>>(),
            )
        })
        .collect();
    let grants = (
        subject,
        space_id,
        spaces.as_deref().map(sorted),
        sorted(scopes),
        security_level,
        sorted(security_labels),
        ordered_clearances,
        subject_allowlist.as_deref().map(sorted),
        sorted(purpose),
        bypass_abac,
    );
    // Keep the original assertion-export binding representation compatible.
    let bytes = serde_json::to_vec(&(domain, grants, selection))?;
    Ok(hex::encode(Sha256::digest(bytes)))
}

const RETENTION_SECONDS: i64 = 7 * 24 * 60 * 60;
const DOMAIN: &str = "recall.viewer.disclosure.v1";
#[derive(Debug)]
pub(super) struct Failure {
    status: StatusCode,
    code: &'static str,
    message: &'static str,
}

impl From<Failure> for (StatusCode, Json<ApiError>) {
    fn from(error: Failure) -> Self {
        (
            error.status,
            Json(ApiError {
                code: error.code.into(),
                message: error.message.into(),
                details: None,
            }),
        )
    }
}

impl axum::response::IntoResponse for Failure {
    fn into_response(self) -> axum::response::Response {
        <(StatusCode, Json<ApiError>)>::from(self).into_response()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Selection {
    Entities(Option<EntityType>),
    Assertions(super::assertions::InventorySelection),
}

impl Selection {
    const fn kind(&self) -> TableName {
        match self {
            Self::Entities(_) => TableName::Entity,
            Self::Assertions(_) => TableName::Assertion,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    binding: String,
    selection: Selection,
    // Preserve a previously disclosed ID after it becomes invisible. Within
    // this receipt's original lifetime it may be restored with the same ID.
    disclosed: BTreeMap<RecordId, Option<String>>,
    exp: i64,
}

const fn failure(status: StatusCode, code: &'static str, message: &'static str) -> Failure {
    Failure {
        status,
        code,
        message,
    }
}
pub(super) const fn invalid_selection() -> Failure {
    failure(
        StatusCode::BAD_REQUEST,
        "INVALID_SELECTION",
        "Disclosure receipts require a live, unranked directory page of 1 to 100 rows.",
    )
}
pub(super) const fn unavailable() -> Failure {
    failure(
        StatusCode::SERVICE_UNAVAILABLE,
        "VIEW_UNAVAILABLE",
        "Could not verify the current projected records. Retry with the same receipt.",
    )
}
const fn expired() -> Failure {
    failure(
        StatusCode::GONE,
        "CURSOR_EXPIRED",
        "The disclosure receipt has expired or cannot be verified. Reload the directory.",
    )
}
const fn resync() -> Failure {
    failure(
        StatusCode::CONFLICT,
        "RESYNC_REQUIRED",
        "Reload the directory for this reader and selection.",
    )
}

const MAX_RECEIPT_BYTES: usize = 32_768;

const RECEIPT_DOMAIN: &[u8] = DOMAIN.as_bytes();
const PAGE_DOMAIN: &[u8] = b"recall.viewer.directory-page.v1";

fn encode<T: Serialize>(
    key: &ViewerCursorKey,
    domain: &'static [u8],
    claims: &T,
) -> Result<String, Failure> {
    let payload = serde_json::to_vec(claims).map_err(|_| unavailable())?;
    let token = URL_SAFE_NO_PAD.encode(key.seal(domain, payload).map_err(|_| unavailable())?);
    if token.len() > MAX_RECEIPT_BYTES {
        return Err(failure(
            StatusCode::BAD_REQUEST,
            "INVALID_SELECTION",
            "This filter exceeds the disclosure receipt size limit.",
        ));
    }
    Ok(token)
}

fn decode<T: serde::de::DeserializeOwned>(
    key: &ViewerCursorKey,
    domain: &'static [u8],
    token: &str,
) -> Result<T, Failure> {
    if token.len() > MAX_RECEIPT_BYTES {
        return Err(expired());
    }
    let mut buffer = URL_SAFE_NO_PAD.decode(token).map_err(|_| expired())?;
    let payload = key.open(domain, &mut buffer).ok_or_else(expired)?;
    serde_json::from_slice(payload).map_err(|_| expired())
}

pub(super) fn space_key(
    storage: Option<&StorageClient>,
    space: &str,
) -> Result<ViewerCursorKey, Failure> {
    ViewerCursorKey::new(storage.ok_or_else(unavailable)?, space).map_err(|_| unavailable())
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct DirectoryPage {
    binding: String,
    after: String,
    exp: i64,
}

pub(super) fn page_after(
    key: &ViewerCursorKey,
    binding: &str,
    token: &str,
) -> Result<String, Failure> {
    if token.len() > 2048 {
        return Err(expired());
    }
    let page: DirectoryPage = decode(key, PAGE_DOMAIN, token)?;
    if page.exp <= Utc::now().timestamp() {
        return Err(expired());
    }
    if binding != page.binding {
        return Err(resync());
    }
    Ok(page.after)
}

pub(super) fn page_next(
    key: &ViewerCursorKey,
    binding: String,
    after: String,
) -> Result<String, Failure> {
    let page = DirectoryPage {
        binding,
        after,
        exp: Utc::now().timestamp() + RETENTION_SECONDS,
    };
    encode(key, PAGE_DOMAIN, &page)
}

fn row_version<T: Serialize>(row: &T) -> Result<String, Failure> {
    let mut json = serde_json::to_value(row).map_err(|_| unavailable())?;
    json.sort_all_objects();
    Ok(hex::encode(Sha256::digest(
        serde_json::to_vec(&json).map_err(|_| unavailable())?,
    )))
}

pub(super) fn issue<T: elephant_storage::read_eligibility::CurrentRead + Serialize>(
    key: &ViewerCursorKey,
    principal: &Principal,
    selection: Selection,
    rows: &[T],
) -> Result<String, Failure> {
    if rows.len() > viewer_rows::MAX_ROWS {
        return Err(invalid_selection());
    }
    let mut receipt = Receipt {
        binding: reader_binding(principal, DOMAIN, &selection).map_err(|_| unavailable())?,
        selection,
        disclosed: BTreeMap::new(),
        exp: Utc::now().timestamp() + RETENTION_SECONDS,
    };
    for row in rows {
        let id = row.read_base().id.clone();
        if id.table() != receipt.selection.kind()
            || receipt
                .disclosed
                .insert(id, Some(row_version(row)?))
                .is_some()
        {
            return Err(unavailable());
        }
    }
    encode(key, RECEIPT_DOMAIN, &receipt)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Check {
    receipt: String,
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Change {
    Upsert {
        id: RecordId,
        version: String,
        row: serde_json::Value,
    },
    Gone {
        id: RecordId,
    },
}

#[derive(Serialize)]
struct Checked {
    records: Vec<Change>,
    receipt: String,
}

#[derive(Clone)]
struct Viewer {
    storage: StorageClient,
    authz: AuthzState,
}

pub fn router(storage: StorageClient, authz: AuthzState) -> axum::Router {
    axum::Router::new()
        .route("/v1/viewer/{kind}/recheck", axum::routing::post(recheck))
        .with_state(Viewer { storage, authz })
}

fn verify(
    key: &ViewerCursorKey,
    token: &str,
    principal: &Principal,
    kind: TableName,
) -> Result<Receipt, Failure> {
    let receipt: Receipt = decode(key, RECEIPT_DOMAIN, token)?;
    if receipt.exp <= Utc::now().timestamp() {
        return Err(expired());
    }
    if receipt.selection.kind() != kind
        || receipt.binding
            != reader_binding(principal, DOMAIN, &receipt.selection).map_err(|_| unavailable())?
    {
        return Err(resync());
    }
    if receipt.disclosed.len() > viewer_rows::MAX_ROWS
        || receipt.disclosed.keys().any(|id| id.table() != kind)
    {
        return Err(expired());
    }
    Ok(receipt)
}

async fn recheck(
    State(state): State<Viewer>,
    Extension(principal): Extension<Principal>,
    Path(kind): Path<String>,
    Json(check): Json<Check>,
) -> Result<Json<Checked>, Failure> {
    let table = match kind.as_str() {
        "entities" => TableName::Entity,
        "assertions" => TableName::Assertion,
        _ => {
            return Err(failure(
                StatusCode::NOT_FOUND,
                "NOT_FOUND",
                "Unknown directory.",
            ))
        }
    };
    let space = require_space_id(&principal).map_err(|_| {
        failure(
            StatusCode::FORBIDDEN,
            "ACCESS_DENIED",
            "Missing authenticated space.",
        )
    })?;
    let key = space_key(Some(&state.storage), &space)?;
    let mut receipt = verify(&key, &check.receipt, &principal, table)?;
    let scope = match table {
        TableName::Entity => "read:entity",
        _ => "read:assertion",
    };
    state
        .authz
        .authorize_space_scope(&principal, &space, scope)
        .map_err(|_| resync())?;
    if receipt.disclosed.is_empty() {
        return Ok(Json(Checked {
            records: Vec::new(),
            receipt: check.receipt,
        }));
    }
    let ids = receipt.disclosed.keys().cloned().collect::<Vec<_>>();
    let canonical = CanonicalRepository::new(state.storage.clone());
    let before = canonical
        .observe_epoch(&space)
        .await
        .map_err(|_| unavailable())?;
    let read = || checked_batch(&state, &principal, &space, &ids, &receipt.selection, scope);
    let current = read().await?;
    let moved = canonical
        .observe_epoch(&space)
        .await
        .map_err(|_| unavailable())?
        != before;
    drop(canonical);
    if moved && read().await? != current {
        return Err(unavailable());
    }
    let mut records = Vec::new();
    for (id, prior) in &mut receipt.disclosed {
        if let Some(row) = current.get(id) {
            let version = row_version(row)?;
            if prior.as_ref() != Some(&version) {
                records.push(Change::Upsert {
                    id: id.clone(),
                    version: version.clone(),
                    row: row.clone(),
                });
                *prior = Some(version);
            }
        } else if prior.take().is_some() {
            records.push(Change::Gone { id: id.clone() });
        }
    }
    let next = if records.is_empty() {
        check.receipt
    } else {
        encode(&key, RECEIPT_DOMAIN, &receipt)?
    };
    Ok(Json(Checked {
        records,
        receipt: next,
    }))
}

pub(super) fn matches_entity(row: &Entity, kind: Option<&EntityType>) -> bool {
    row.status == EntityStatus::Active
        && !elephant_storage::entity_repository::is_source_inventory_entity(row)
        && kind.is_none_or(|t| t == &row.entity_type)
}

type VisibleRows = BTreeMap<RecordId, serde_json::Value>;

async fn checked_batch(
    state: &Viewer,
    principal: &Principal,
    space: &str,
    ids: &[RecordId],
    selection: &Selection,
    scope: &str,
) -> Result<VisibleRows, Failure> {
    let withheld = Arc::new(AtomicUsize::new(0));
    let current =
        elephant_storage::read_eligibility::count_integrity_withheld(withheld.clone(), async {
            match selection {
                Selection::Entities(kind) => {
                    project(
                        state,
                        principal,
                        ids,
                        scope,
                        viewer_rows::entities(&state.storage, space, ids)
                            .await
                            .map_err(|_| unavailable())?,
                        |e: &Entity| matches_entity(e, kind.as_ref()),
                        true,
                    )
                    .await
                }
                Selection::Assertions(filter) => {
                    project(
                        state,
                        principal,
                        ids,
                        scope,
                        viewer_rows::assertions(&state.storage, space, ids)
                            .await
                            .map_err(|_| unavailable())?,
                        |a: &Assertion| filter.matches(a),
                        filter.include_lapsed,
                    )
                    .await
                }
            }
        })
        .await?;
    if withheld.load(Ordering::Relaxed) != 0 {
        return Err(unavailable());
    }
    Ok(current)
}

async fn project<
    T: elephant_storage::read_eligibility::CurrentRead
        + elephant_types::records::HasSecurity
        + Serialize,
>(
    state: &Viewer,
    principal: &Principal,
    ids: &[RecordId],
    scope: &str,
    rows: Vec<T>,
    matches: impl FnMut(&T) -> bool,
    include_lapsed: bool,
) -> Result<VisibleRows, Failure> {
    let mut seen = BTreeSet::new();
    for row in &rows {
        let id = &row.read_base().id;
        if !ids.contains(id) || !seen.insert(id) {
            return Err(unavailable());
        }
    }
    let projected = super::current_read::filter_prepared_view(
        Some(&state.storage),
        &state.authz,
        &state.authz.prepare(principal),
        rows.into_iter().filter(matches).collect(),
        scope,
        ids.len(),
        include_lapsed,
    )
    .await
    .map_err(|_| unavailable())?;
    projected
        .into_iter()
        .map(|row| {
            Ok((
                row.read_base().id.clone(),
                serde_json::to_value(&row).map_err(|_| unavailable())?,
            ))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    #[tokio::test]
    async fn viewer_disclosure_expiration_does_not_move_on_reissue() {
        let principal = Principal {
            subject: "viewer".into(),
            space_id: Some("space".into()),
            ..Default::default()
        };
        let storage = StorageClient::new_embedded().await.unwrap();
        let key = space_key(Some(&storage), "space").unwrap();
        let other_space = space_key(Some(&storage), "other").unwrap();
        let selection = Selection::Entities(None);
        let mut receipt = Receipt {
            binding: reader_binding(&principal, DOMAIN, &selection).unwrap(),
            selection,
            disclosed: BTreeMap::new(),
            exp: Utc::now().timestamp() + 120,
        };
        let token = encode(&key, RECEIPT_DOMAIN, &receipt).unwrap();
        let checked = verify(&key, &token, &principal, TableName::Entity).unwrap();
        assert_eq!(checked.exp, receipt.exp);
        assert!(verify(&other_space, &token, &principal, TableName::Entity).is_err());
        receipt.exp = Utc::now().timestamp() - 1;
        let expired = encode(&key, RECEIPT_DOMAIN, &receipt).unwrap();
        assert!(matches!(
            verify(&key, &expired, &principal, TableName::Entity),
            Err(Failure {
                status: StatusCode::GONE,
                ..
            })
        ));
    }
}
