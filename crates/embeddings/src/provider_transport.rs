//! Service-owned reuse of provider HTTP transports (R-O04).
//!
//! Each governed provider call used to build its own HTTP client, so every
//! embedding paid a new connection and TLS session to the provider. One
//! client, with its connection pool, is kept per approved binding and
//! connection identity. A changed binding, endpoint, account or credential
//! generation gets a new client. A client carries no credential, approval or
//! usage state: authority is still checked and the key still sent per call.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use elephant_types::provider_binding::ResolvedModelBinding;

use crate::{EmbeddingError, EmbeddingResult};

/// Most clients kept at once; the oldest goes first.
const MAX_TRANSPORTS: usize = 32;

/// An idle pooled connection is closed after this, well before a provider's
/// own keep-alive limit, so a request rarely meets a connection the provider
/// already closed (that costs a retried attempt).
const POOL_IDLE: std::time::Duration = std::time::Duration::from_secs(30);

/// Which approved binding and connection a client serves.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct TransportKey {
    space_id: String,
    binding_id: String,
    connection_id: String,
    provider: String,
    endpoint: String,
    account_id: String,
    credential_ref: Option<String>,
    credential_generation: u64,
}

impl TransportKey {
    pub(crate) fn of(binding: &ResolvedModelBinding) -> Self {
        let connection = &binding.connection;
        Self {
            space_id: binding.provenance.config.space_id.clone(),
            binding_id: binding.provenance.binding_id.clone(),
            connection_id: connection.id.clone(),
            provider: connection.provider.clone(),
            endpoint: connection.endpoint.clone(),
            account_id: connection.account_id.clone(),
            credential_ref: connection.credential_ref.clone(),
            credential_generation: connection.credential_generation,
        }
    }

    /// Clients of the same binding slot: a newer key replaces an older one.
    fn same_slot(&self, other: &Self) -> bool {
        self.space_id == other.space_id && self.binding_id == other.binding_id
    }
}

/// Provider HTTP clients shared by fresh dispatch handles of one service.
#[derive(Default)]
pub struct ProviderTransports {
    clients: Mutex<Vec<(TransportKey, reqwest::Client)>>,
    constructions: AtomicUsize,
}

impl std::fmt::Debug for ProviderTransports {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ProviderTransports")
            .field("constructions", &self.constructions())
            .finish_non_exhaustive()
    }
}

impl ProviderTransports {
    /// The redirect-free client for `binding`'s current connection, built on
    /// first use and whenever the binding or its credential changed.
    ///
    /// # Errors
    /// Fails if a redirect-free HTTP client cannot be constructed.
    pub fn client(&self, binding: &ResolvedModelBinding) -> EmbeddingResult<reqwest::Client> {
        let key = TransportKey::of(binding);
        if let Some(client) = self.cached(&key)? {
            return Ok(client);
        }
        // Built outside the lock: a build loads the TLS trust roots.
        self.keep(key, Self::build()?)
    }

    pub(crate) fn build() -> EmbeddingResult<reqwest::Client> {
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .pool_idle_timeout(POOL_IDLE)
            .build()
            .map_err(|_| {
                EmbeddingError::ProviderError("cannot initialize approved transport".into())
            })
    }

    /// Keeps `built` for `key`, unless a concurrent first call kept its own
    /// client meanwhile: then that one is shared and `built` is dropped.
    pub(crate) fn keep(
        &self,
        key: TransportKey,
        built: reqwest::Client,
    ) -> EmbeddingResult<reqwest::Client> {
        let mut clients = self.lock()?;
        if let Some((_, kept)) = clients.iter().find(|(current, _)| current == &key) {
            return Ok(kept.clone());
        }
        self.constructions.fetch_add(1, Ordering::Relaxed);
        clients.retain(|(current, _)| !current.same_slot(&key));
        if clients.len() >= MAX_TRANSPORTS {
            clients.remove(0);
        }
        clients.push((key, built.clone()));
        drop(clients);
        Ok(built)
    }

    fn cached(&self, key: &TransportKey) -> EmbeddingResult<Option<reqwest::Client>> {
        Ok(self
            .lock()?
            .iter()
            .find(|(current, _)| current == key)
            .map(|(_, client)| client.clone()))
    }

    fn lock(
        &self,
    ) -> EmbeddingResult<std::sync::MutexGuard<'_, Vec<(TransportKey, reqwest::Client)>>> {
        self.clients
            .lock()
            .map_err(|_| EmbeddingError::ProviderError("provider transports poisoned".into()))
    }

    /// Clients kept during this owner's lifetime (a client a concurrent first
    /// call built but did not keep is not counted).
    #[must_use]
    pub fn constructions(&self) -> usize {
        self.constructions.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
#[path = "provider_transport_probe_tests.rs"]
mod probe;
