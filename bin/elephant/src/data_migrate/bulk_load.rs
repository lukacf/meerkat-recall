//! Staged bulk loading for a fresh transfer target.
//!
//! The complete schema, including every migration receipt, is applied first.
//! Before the row copy, the row events and full-text (SEARCH) indexes of the
//! tables the copy writes are recorded exactly (`INFO FOR TABLE`) and removed.
//! Every event must be a reviewed kind whose effects are known. After the copy,
//! those effects are applied once per space from the write census, inside one
//! transaction with explicit before/after guards. Then the recorded indexes
//! and events are defined again and `INFO FOR TABLE` must equal the record.
//!
//! Effects replayed per created row, as the reviewed events would apply them:
//! - canonical predicate fence: the space's `canonical_epoch` gets a new epoch;
//! - erased reference fence: the space's `source_erasure_guard` revision
//!   advances by one, after the same reservation and membership checks. A bulk
//!   target has no erasure memberships, so no row can reference erased data;
//!   the replay asserts that instead of tokenizing every row;
//! - index generation: `space_config.processing.index_generation` advances by
//!   one, which also fires the configuration row's own fence events;
//! - physical read fence: the row's `native_read_fence` bucket is written.
//!
//! Vector partitions created during the copy carry no events. Their HNSW
//! index is deferred; the report lists them and the vectors stay complete.
//! Any failure leaves the transfer marker in place and the target unready.

use anyhow::{bail, ensure, Context};
use elephant_storage::canonical_extension::{NativeExtensionValue as Native, NativeQueryValue};
use elephant_storage::transfer_batch::WriteCensus;
use elephant_storage::StorageClient;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

/// Effect class of a reviewed row event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum EventKind {
    Epoch,
    Guard,
    IndexGeneration,
    PhysicalReadFence,
}

/// Reviewed event bodies by name and SHA-256 of the definition with its table
/// name replaced by `⟨table⟩`. An unknown name or body refuses the bulk load.
/// For a created row every listed body has exactly its kind's effect.
const REVIEWED_EVENTS: &[(&str, &str, EventKind)] = &[
    // 031: epoch for the row's space.
    (
        "canonical_predicate_fence",
        "c70eeba92ef53b84bf5de55bd3834266c3952dbb4315b27a134ac283f293a3ce",
        EventKind::Epoch,
    ),
    // 045: semantic-field variant; a create always advances the epoch.
    (
        "canonical_predicate_fence",
        "6e9156908b4d38997a5b7a4150d281631a22c16342e88ce389bbb9d8789c839d",
        EventKind::Epoch,
    ),
    // 039 and the native reference event: guard with reference check.
    (
        "erased_reference_fence",
        "8124622769d1aede426a7f98a688f6958596b8f21ea29b397e0331648b81742f",
        EventKind::Guard,
    ),
    // 039 on system_event: an erasure event under reservation skips only the
    // reference check; the guard still advances.
    (
        "erased_reference_fence",
        "e0807c51e3a2ad32854b06bb161841ba69002225e971412a458906027206a661",
        EventKind::Guard,
    ),
    // 033: one processing index generation per content write.
    (
        "doc_index_generation",
        "e4d74a8ccd109bb11cff2bebc5cdee939358a3802db1c4dfc9198bf8a41dda45",
        EventKind::IndexGeneration,
    ),
    (
        "entity_index_generation",
        "9b7f5a63726f9cdc8aa5c9707da2e2bf26698c337d09830c8f04979468a2e5a7",
        EventKind::IndexGeneration,
    ),
    (
        "node_index_generation",
        "c886ac6851fe772e3518bfea591c67c152b024d839634f4da013762e44913a70",
        EventKind::IndexGeneration,
    ),
    (
        "revision_index_generation",
        "679824b8810f9b6d051ec81ab7668de1f87b8c56d543489355a865d9b6eeecbf",
        EventKind::IndexGeneration,
    ),
    (
        "source_index_generation",
        "c513570db4bba4e0c99e961fe5b6830a7e14fd9abd83affa21f5241927f6e13a",
        EventKind::IndexGeneration,
    ),
    // 043: the document's physical read fence bucket.
    (
        "physical_read_fence",
        "7ebbb2a30184ef14d0f1d01ba565df470ce68d7bb619d5abdd50110f3cf85bd7",
        EventKind::PhysicalReadFence,
    ),
];

fn template_sha256(table: &str, definition: &str) -> String {
    let template = definition
        .replacen(&format!(" ON {table} "), " ON ⟨table⟩ ", 1)
        .replace(&format!("'{table}'"), "'⟨table⟩'");
    hex::encode(Sha256::digest(template.as_bytes()))
}

fn classify(table: &str, name: &str, definition: &str) -> anyhow::Result<EventKind> {
    let sha = template_sha256(table, definition);
    REVIEWED_EVENTS
        .iter()
        .find(|(known, digest, _)| *known == name && *digest == sha)
        .map(|(_, _, kind)| *kind)
        .with_context(|| format!("bulk load has no reviewed effect rule for event {name} on {table} (template {sha})"))
}

fn identifier(table: &str) -> anyhow::Result<&str> {
    ensure!(
        !table.is_empty()
            && table
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_'),
        "bulk load table name is not a plain identifier"
    );
    Ok(table)
}

async fn table_info(dst: &StorageClient, table: &str) -> anyhow::Result<Native> {
    let mut response = dst
        .query_checked(&format!("INFO FOR TABLE {}", identifier(table)?))
        .await?;
    let info: NativeQueryValue = response.take(0)?;
    let info = info.into_inner();
    ensure!(
        matches!(info, Native::Object(_)),
        "table info is not an object"
    );
    Ok(info)
}

fn definitions(info: &Native, section: &str) -> anyhow::Result<BTreeMap<String, String>> {
    let Native::Object(info) = info else {
        bail!("table info is not an object");
    };
    let Some(Native::Object(section)) = info.get(section) else {
        bail!("table info has no {section}");
    };
    section
        .iter()
        .map(|(name, definition)| match definition {
            Native::Strand(definition) => Ok((name.clone(), definition.0.clone())),
            _ => bail!("table info definition is not a string"),
        })
        .collect()
}

#[derive(Debug)]
struct StagedTable {
    info: Native,
    events: BTreeMap<String, (EventKind, String)>,
    search_indexes: BTreeMap<String, String>,
}

/// One table's recorded SEARCH index definitions, by name.
type SearchRebuild = (String, BTreeMap<String, String>);

/// The background worker rebuilding SEARCH indexes, one table at a time.
/// Concurrent `DEFINE INDEX` statements conflict on shared definitions, so
/// rebuilds run in order; they still overlap the copy of later tables.
#[derive(Debug)]
struct SearchWorker {
    queue: tokio::sync::mpsc::UnboundedSender<SearchRebuild>,
    task: tokio::task::JoinHandle<anyhow::Result<f64>>,
}

/// Recorded definitions removed for the copy; restored by [`BulkLoad::finish`].
#[derive(Debug)]
pub(super) struct BulkLoad {
    tables: BTreeMap<String, StagedTable>,
    search_started: BTreeSet<String>,
    search_worker: Option<SearchWorker>,
    #[cfg(test)]
    hooks: Option<std::sync::Arc<super::streaming::TestHooks>>,
}

/// Per-space effect accounting written to the transfer report.
#[derive(Debug, Default, serde::Serialize)]
struct SpaceEffects {
    created_rows: u64,
    guard_writes: u64,
    index_generation_writes: u64,
    configuration_present: bool,
    canonical_epoch: bool,
}

impl BulkLoad {
    /// Record and remove the events and SEARCH indexes of `tables`.
    pub(super) async fn begin(
        dst: &StorageClient,
        tables: &BTreeSet<String>,
    ) -> anyhow::Result<Self> {
        let present = dst
            .list_tables()
            .await?
            .into_iter()
            .collect::<BTreeSet<_>>();
        let mut staged = BTreeMap::new();
        let mut sql = String::from("BEGIN TRANSACTION;\n");
        for table in tables.iter().filter(|table| present.contains(*table)) {
            identifier(table)?;
            let info = table_info(dst, table).await?;
            let mut events = BTreeMap::new();
            for (name, definition) in definitions(&info, "events")? {
                identifier(&name)?;
                let kind = classify(table, &name, &definition)?;
                writeln!(sql, "REMOVE EVENT {name} ON TABLE {table};")?;
                events.insert(name, (kind, definition));
            }
            let mut search_indexes = BTreeMap::new();
            for (name, definition) in definitions(&info, "indexes")? {
                if definition.contains(" SEARCH ") {
                    identifier(&name)?;
                    writeln!(sql, "REMOVE INDEX {name} ON TABLE {table};")?;
                    search_indexes.insert(name, definition);
                }
            }
            staged.insert(
                table.clone(),
                StagedTable {
                    info,
                    events,
                    search_indexes,
                },
            );
        }
        sql.push_str("COMMIT TRANSACTION;");
        dst.query_checked(&sql).await?;
        Ok(Self {
            tables: staged,
            search_started: BTreeSet::new(),
            search_worker: None,
            #[cfg(test)]
            hooks: None,
        })
    }

    #[cfg(test)]
    pub(super) fn with_hooks(
        mut self,
        hooks: Option<std::sync::Arc<super::streaming::TestHooks>>,
    ) -> Self {
        self.hooks = hooks;
        self
    }

    /// Stop SEARCH submissions and cancel and await the worker. Used on every
    /// failure path, so no rebuild outlives the transfer that started it.
    pub(super) async fn cancel_search(&mut self) {
        if let Some(SearchWorker { queue, task }) = self.search_worker.take() {
            drop(queue);
            task.abort();
            let _ = task.await;
        }
    }

    /// Queue `table`'s recorded SEARCH indexes for rebuilding once its rows
    /// are final. [`Self::finish`] waits for every rebuild before restoring
    /// events.
    pub(super) fn start_search_rebuild(&mut self, dst: &StorageClient, table: &str) {
        let Some(staged) = self.tables.get(table) else {
            return;
        };
        if staged.search_indexes.is_empty() || !self.search_started.insert(table.to_owned()) {
            return;
        }
        let worker = self.search_worker.get_or_insert_with(|| {
            let (queue, mut tables) = tokio::sync::mpsc::unbounded_channel::<SearchRebuild>();
            let dst = dst.clone();
            #[cfg(test)]
            let hooks = self.hooks.clone();
            let task = tokio::spawn(async move {
                #[cfg(test)]
                let stopped = hooks.map(|hooks| {
                    hooks
                        .search_started
                        .store(true, std::sync::atomic::Ordering::SeqCst);
                    let hold = hooks.hold;
                    (
                        super::streaming::StoppedFlag(hooks, |hooks| &hooks.search_stopped),
                        hold,
                    )
                });
                let started = std::time::Instant::now();
                while let Some((table, indexes)) = tables.recv().await {
                    #[cfg(test)]
                    if let Some((_, hold)) = &stopped {
                        tokio::time::sleep(*hold).await;
                    }
                    for (name, definition) in indexes {
                        // A definition commits only after its blocking build
                        // completes; an exact committed definition after an
                        // error is a finished build.
                        if let Err(error) = dst.query_checked(&format!("{definition};")).await {
                            let info = table_info(&dst, &table).await?;
                            ensure!(
                                definitions(&info, "indexes")?.get(&name) == Some(&definition),
                                "search index rebuild failed on {table}: {error}"
                            );
                        }
                    }
                }
                Ok(started.elapsed().as_secs_f64())
            });
            SearchWorker { queue, task }
        });
        // A send fails only when the worker has stopped; its error is
        // reported when finish awaits it.
        let _ = worker
            .queue
            .send((table.to_owned(), staged.search_indexes.clone()));
    }

    fn kinds(&self, table: &str) -> BTreeSet<EventKind> {
        self.tables
            .get(table)
            .map(|staged| staged.events.values().map(|(kind, _)| *kind).collect())
            .unwrap_or_default()
    }

    /// Apply the deferred effects of `census`, rebuild the SEARCH indexes and
    /// restore every recorded definition. `fence_buckets` are the exact
    /// `native_read_fence` keys of the copied documents.
    pub(super) async fn finish(
        mut self,
        dst: &StorageClient,
        census: &WriteCensus,
        deferred_partitions: &BTreeSet<String>,
        fence_buckets: &BTreeSet<String>,
        expected_target_index_writes: (&str, u64),
    ) -> anyhow::Result<serde_json::Value> {
        let finished = self
            .finish_inner(
                dst,
                census,
                deferred_partitions,
                fence_buckets,
                expected_target_index_writes,
            )
            .await;
        if finished.is_err() {
            self.cancel_search().await;
        }
        finished
    }

    async fn finish_inner(
        &mut self,
        dst: &StorageClient,
        census: &WriteCensus,
        deferred_partitions: &BTreeSet<String>,
        fence_buckets: &BTreeSet<String>,
        expected_target_index_writes: (&str, u64),
    ) -> anyhow::Result<serde_json::Value> {
        #[cfg(test)]
        super::streaming::TestHooks::inject(self.hooks.as_ref(), "finalize")?;
        ensure!(census.other == 0, "bulk load replays creates only");
        for partition in deferred_partitions {
            ensure!(
                definitions(&table_info(dst, partition).await?, "events")?.is_empty(),
                "deferred vector partition has row events"
            );
        }
        let mut spaces = BTreeMap::<String, SpaceEffects>::new();
        let mut fence_writes = 0_u64;
        for ((table, space), count) in &census.created {
            ensure!(
                self.tables.contains_key(table) || deferred_partitions.contains(table),
                "bulk load wrote an unstaged table {table}"
            );
            ensure!(!space.trim().is_empty(), "bulk load row has no space");
            let effects = spaces.entry(space.clone()).or_default();
            effects.created_rows += count;
            for kind in self.kinds(table) {
                match kind {
                    EventKind::Epoch => effects.canonical_epoch = true,
                    EventKind::Guard => effects.guard_writes += count,
                    EventKind::IndexGeneration => effects.index_generation_writes += count,
                    EventKind::PhysicalReadFence => {
                        ensure!(table == "doc", "physical read fence outside doc");
                        fence_writes += count;
                    }
                }
            }
        }
        ensure!(
            fence_writes == 0 || !fence_buckets.is_empty(),
            "physical read fence buckets missing"
        );
        let configuration = self.kinds("space_config");
        ensure!(
            self.tables.contains_key("space_config"),
            "bulk load requires staged space configuration events"
        );
        for (space, effects) in &mut spaces {
            if effects.index_generation_writes == 0 {
                continue;
            }
            let mut response = dst
                .query_bind_checked(
                    "RETURN count(SELECT id FROM space_config WHERE space_id = $space AND deleted_at = NONE AND processing != NONE)",
                    BTreeMap::from([("space".to_owned(), Native::from(space.clone()))]),
                )
                .await?;
            let rows: Option<u64> = response.take(0)?;
            match rows {
                Some(0) => {}
                Some(1) => {
                    effects.configuration_present = true;
                    // Each original UPDATE fires the configuration row's events.
                    for kind in &configuration {
                        match kind {
                            EventKind::Epoch => effects.canonical_epoch = true,
                            EventKind::Guard => {
                                effects.guard_writes += effects.index_generation_writes;
                            }
                            _ => bail!("unexpected space configuration event kind"),
                        }
                    }
                }
                _ => bail!("ambiguous processing configuration for a bulk load space"),
            }
        }
        let (target, target_writes) = expected_target_index_writes;
        let counted = spaces
            .get(target)
            .filter(|effects| effects.configuration_present)
            .map_or(0, |effects| effects.index_generation_writes);
        ensure!(
            counted == target_writes,
            "bulk load index generation census differs from copied visibility writes"
        );
        let effects_started = std::time::Instant::now();
        self.apply(dst, &spaces, fence_writes > 0, fence_buckets)
            .await?;
        let effects_seconds = effects_started.elapsed().as_secs_f64();
        let restore_started = std::time::Instant::now();
        let search_seconds = self.restore(dst).await?;
        Ok(serde_json::json!({
            "format": "recall-bulk-load-v1",
            "staged_tables": self.tables.iter().map(|(table, staged)| (table.clone(), serde_json::json!({
                "events": staged.events.iter().map(|(name, (kind, _))| (name.clone(), format!("{kind:?}"))).collect::<BTreeMap<_, _>>(),
                "search_indexes": staged.search_indexes.keys().collect::<Vec<_>>(),
            }))).collect::<BTreeMap<_, _>>(),
            "space_effects": spaces,
            "physical_read_fence_buckets": if fence_writes > 0 { fence_buckets.len() } else { 0 },
            "deferred_ann_partitions": deferred_partitions,
            "schema_restored_verified": true,
            "effects_seconds": effects_seconds,
            "search_index_build_seconds": search_seconds,
            "restore_seconds": restore_started.elapsed().as_secs_f64(),
        }))
    }

    async fn apply(
        &self,
        dst: &StorageClient,
        spaces: &BTreeMap<String, SpaceEffects>,
        fences: bool,
        fence_buckets: &BTreeSet<String>,
    ) -> anyhow::Result<()> {
        let mut sql = String::from("BEGIN TRANSACTION;\n");
        let mut bindings = BTreeMap::<String, Native>::new();
        if fences {
            for (index, key) in fence_buckets.iter().enumerate() {
                bindings.insert(format!("fence_{index}"), Native::from(key.clone()));
                writeln!(sql, "LET $fence_id_{index} = type::thing('native_read_fence', $fence_{index}); IF (SELECT * FROM ONLY $fence_id_{index}) != NONE {{ THROW 'bulk load fence exists'; }}; CREATE $fence_id_{index} SET version = 1, nonce = <string> rand::uuid() RETURN NONE;")?;
            }
        }
        for (index, (space, effects)) in spaces.iter().enumerate() {
            bindings.insert(format!("space_{index}"), Native::from(space.clone()));
            if effects.configuration_present {
                bindings.insert(
                    format!("generation_{index}"),
                    Native::from(i64::try_from(effects.index_generation_writes)?),
                );
                writeln!(sql, "LET $config_{index} = SELECT VALUE processing.index_generation FROM space_config WHERE space_id = $space_{index} AND deleted_at = NONE AND processing != NONE; UPDATE space_config SET processing.index_generation += $generation_{index}, updated_at = time::now() WHERE space_id = $space_{index} AND deleted_at = NONE AND processing != NONE RETURN NONE; IF (SELECT VALUE processing.index_generation FROM space_config WHERE space_id = $space_{index} AND deleted_at = NONE AND processing != NONE) != [$config_{index}[0] + $generation_{index}] {{ THROW 'bulk load index generation differs'; }};")?;
            }
            if effects.canonical_epoch {
                writeln!(sql, "UPSERT type::thing('canonical_epoch', $space_{index}) SET space_id = $space_{index}, epoch = <string> rand::uuid() RETURN NONE;")?;
            }
            if effects.guard_writes > 0 {
                bindings.insert(
                    format!("guard_writes_{index}"),
                    Native::from(i64::try_from(effects.guard_writes)?),
                );
                // The guard function creates or validates the guard, refuses a
                // reservation or membership drift and advances it once.
                writeln!(sql, "IF count(SELECT id FROM source_erasure_membership WHERE space_id = $space_{index}) != 0 {{ THROW 'bulk load requires no erasure memberships'; }}; LET $guard_before_{index} = (SELECT VALUE revision FROM ONLY type::thing('source_erasure_guard', $space_{index})) ?? 0; IF !fn::recall_reference_guard({{ space_id: $space_{index} }}, true) {{ THROW 'bulk load reference guard refused'; }}; UPDATE type::thing('source_erasure_guard', $space_{index}) SET revision += $guard_writes_{index} - 1 RETURN NONE; IF (SELECT VALUE revision FROM ONLY type::thing('source_erasure_guard', $space_{index})) != $guard_before_{index} + $guard_writes_{index} {{ THROW 'bulk load guard revision differs'; }};")?;
            }
        }
        sql.push_str("COMMIT TRANSACTION;");
        dst.query_bind_checked(&sql, bindings).await?;
        Ok(())
    }

    /// Wait for every recorded SEARCH index rebuild (queueing any not yet
    /// queued), then define the recorded events and compare each table's
    /// info. Returns the rebuild worker's seconds from its first table.
    async fn restore(&mut self, dst: &StorageClient) -> anyhow::Result<f64> {
        let tables: Vec<String> = self.tables.keys().cloned().collect();
        for table in &tables {
            self.start_search_rebuild(dst, table);
        }
        let search_seconds = match self.search_worker.take() {
            Some(SearchWorker { queue, task }) => {
                drop(queue);
                task.await.context("search index build task")??
            }
            None => 0.0,
        };
        let mut sql = String::from("BEGIN TRANSACTION;\n");
        for staged in self.tables.values() {
            for (_, definition) in staged.events.values() {
                writeln!(sql, "{definition};")?;
            }
        }
        sql.push_str("COMMIT TRANSACTION;");
        dst.query_checked(&sql).await?;
        for (table, staged) in &self.tables {
            ensure!(
                table_info(dst, table).await? == staged.info,
                "restored definitions differ on {table}"
            );
        }
        Ok(search_seconds)
    }
}

/// The `native_read_fence` key ("doc:" and three hex digits) of one copied
/// document identity, exactly as `fn::recall_physical_read_fence` derives it.
pub(super) fn physical_read_fence_key(id: &elephant_types::RecordId) -> String {
    let native = elephant_storage::surreal::thing_from_record_id(id);
    let bucket = hex::encode(Sha256::digest(native.to_string().as_bytes()));
    format!("doc:{}", &bucket[..3])
}

#[cfg(test)]
#[path = "bulk_load_tests.rs"]
mod tests;
