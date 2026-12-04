//! Opt-in complete native payload proof at an exclusive, paused maintenance point.
//!
//! This does not mutate the database or initialize an index. A later sealed delta must
//! still validate the full current baseline; outer wait is not a post-close census.
use crate::{StorageClient, StorageError, StorageResult};
use rusqlite::{Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;
use surrealdb::sql::{Thing, Value};

/// Explicit finite selected budgets; large populations are streamed, never truncated.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    /// Maximum rows across the complete capture; exceeding it refuses the proof.
    pub rows: u64,
    /// Maximum complete table declarations, including empty tables.
    pub tables: usize,
    /// Maximum tagged value nodes across all captured rows.
    pub value_nodes: u64,
    /// Maximum tagged value nodes in any one row.
    pub row_value_nodes: usize,
    /// Maximum bytes in the complete private JSONL output.
    pub output_bytes: u64,
    /// Maximum size of the closed expected-ledger file.
    pub ledger_bytes: u64,
    /// Native query page size, from 1 through 256.
    pub page_rows: usize,
}
impl Limits {
    fn validate(&self) -> StorageResult<()> {
        if self.rows == 0
            || self.tables == 0
            || self.value_nodes == 0
            || self.row_value_nodes == 0
            || self.output_bytes == 0
            || self.ledger_bytes == 0
            || !(1..=256).contains(&self.page_rows)
        {
            return Err(invalid());
        }
        Ok(())
    }
}
/// Read one bounded exact limits object without following links or accepting mutation.
pub fn read_limits(path: &Path) -> StorageResult<Limits> {
    let before = regular(path, false)?;
    if before.size > 8192 {
        return Err(invalid());
    }
    let mut file = open_read(path)?;
    if Identity::from(&file.metadata().map_err(io)?) != before {
        return Err(invalid());
    }
    let mut bytes = Vec::new();
    Read::by_ref(&mut file)
        .take(8193)
        .read_to_end(&mut bytes)
        .map_err(io)?;
    if bytes.len() > 8192
        || regular(path, false)? != before
        || Identity::from(&file.metadata().map_err(io)?) != before
    {
        return Err(invalid());
    }
    let limits: Limits = serde_json::from_slice(&bytes).map_err(io)?;
    limits.validate()?;
    Ok(limits)
}
/// Payload-free binding included in the same closed baseline report.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    /// Versioned proof format identifier.
    pub format: String,
    /// Maintenance-held capture point; this is not a post-close census.
    pub capture_point: String,
    /// SHA-256 of the complete private JSONL proof bytes.
    pub sha256: String,
    /// Exact byte length of the complete proof.
    pub bytes: u64,
    /// Number of captured native rows across all declared tables.
    pub rows: u64,
    /// Number of declared native tables, including empty tables.
    pub tables: usize,
    /// SHA-256 of the closed expected ledger used for reconciliation.
    pub ledger_sha256: String,
    /// SHA-256 binding the original or successor baseline metadata.
    pub bindings_sha256: String,
    /// Digest of the complete ordered native table and row inventory.
    pub native_rows_sha256: String,
    /// Canonical epoch observed and rechecked at the capture point.
    pub expected_epoch: String,
    /// Original independently retained erasure journal identity.
    pub journal_identity: String,
}
/// An exclusive create-only output, reserved before opening/mutating a target.
/// Partial output is deliberately retained on any failure and cannot be reused.
pub struct Request {
    path: PathBuf,
    parent: PathBuf,
    parent_identity: Identity,
    output_identity: Identity,
    output: File,
    /// Finite budgets applied to this capture without truncation.
    pub limits: Limits,
    /// Original absolute deadline shared by all capture and finalization work.
    pub deadline: Instant,
}
fn invalid() -> StorageError {
    StorageError::Conflict("native baseline proof incomplete or custody changed".into())
}
fn io(error: impl std::fmt::Display) -> StorageError {
    StorageError::DataIntegrityError(format!("native baseline proof: {error}"))
}
fn tick(deadline: Instant) -> StorageResult<()> {
    if Instant::now() >= deadline {
        Err(invalid())
    } else {
        Ok(())
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
struct Identity {
    dev: u64,
    ino: u64,
    mode: u32,
    uid: u32,
    links: u64,
    size: u64,
    mtime: (i64, i64),
    ctime: (i64, i64),
}
#[cfg(unix)]
impl Identity {
    fn from(meta: &std::fs::Metadata) -> Self {
        use std::os::unix::fs::MetadataExt;
        Self {
            dev: meta.dev(),
            ino: meta.ino(),
            mode: meta.mode(),
            uid: meta.uid(),
            links: meta.nlink(),
            size: meta.size(),
            mtime: (meta.mtime(), meta.mtime_nsec()),
            ctime: (meta.ctime(), meta.ctime_nsec()),
        }
    }
    const fn same_inode(&self, other: &Self) -> bool {
        self.dev == other.dev
            && self.ino == other.ino
            && self.mode == other.mode
            && self.uid == other.uid
            && self.links == other.links
    }
    const fn same_directory(&self, other: &Self) -> bool {
        // Owned scratch subdirectories change a directory's link count. They
        // do not replace its identity; regular files retain the link check.
        self.dev == other.dev
            && self.ino == other.ino
            && self.mode == other.mode
            && self.uid == other.uid
    }
}
fn owner() -> u32 {
    rustix::process::getuid().as_raw()
}
fn directory(path: &Path) -> StorageResult<Identity> {
    let meta = std::fs::symlink_metadata(path).map_err(io)?;
    let identity = Identity::from(&meta);
    if !meta.is_dir()
        || path.canonicalize().map_err(io)? != path
        || identity.uid != owner()
        || identity.mode & 0o022 != 0
    {
        return Err(invalid());
    }
    Ok(identity)
}
fn regular(path: &Path, private: bool) -> StorageResult<Identity> {
    let meta = std::fs::symlink_metadata(path).map_err(io)?;
    let identity = Identity::from(&meta);
    if !meta.is_file()
        || identity.uid != owner()
        || identity.links != 1
        || identity.mode & (if private { 0o077 } else { 0o022 }) != 0
        || path.canonicalize().map_err(io)? != path
    {
        return Err(invalid());
    }
    Ok(identity)
}
fn open_read(path: &Path) -> StorageResult<File> {
    use std::os::unix::fs::OpenOptionsExt;
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)
        .map_err(io)
}
fn file_hash(file: &mut File, maximum: u64, deadline: Instant) -> StorageResult<String> {
    use std::io::{Seek, SeekFrom};
    if file.metadata().map_err(io)?.len() > maximum {
        return Err(invalid());
    }
    file.seek(SeekFrom::Start(0)).map_err(io)?;
    let mut hash = Sha256::new();
    let mut size = 0u64;
    let mut buffer = vec![0u8; 65536].into_boxed_slice();
    loop {
        tick(deadline)?;
        let n = file.read(&mut buffer).map_err(io)?;
        if n == 0 {
            break;
        }
        size = size.checked_add(n as u64).ok_or_else(invalid)?;
        if size > maximum {
            return Err(invalid());
        }
        hash.update(&buffer[..n]);
    }
    Ok(hex::encode(hash.finalize()))
}
fn no_sidecars(path: &Path) -> StorageResult<()> {
    for suffix in ["-wal", "-shm", "-journal"] {
        let mut name = path.as_os_str().to_owned();
        name.push(suffix);
        match std::fs::symlink_metadata(Path::new(&name)) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
            _ => return Err(invalid()),
        }
    }
    Ok(())
}
impl Request {
    /// Reserve a private new file and retain parent/output identities. Deadline
    /// belongs to the original selected invocation and is never reset here.
    pub fn prepare(path: &Path, limits: Limits, deadline: Instant) -> StorageResult<Self> {
        use std::os::unix::fs::OpenOptionsExt;
        limits.validate()?;
        tick(deadline)?;
        if !path.is_absolute() {
            return Err(invalid());
        }
        let parent = path.parent().ok_or_else(invalid)?.to_path_buf();
        let parent_identity = directory(&parent)?;
        let output = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(path)
            .map_err(io)?;
        let output_identity = regular(path, true)?;
        if Identity::from(&output.metadata().map_err(io)?) != output_identity
            || !parent_identity.same_directory(&directory(&parent)?)
        {
            return Err(invalid());
        }
        Ok(Self {
            path: path.into(),
            parent,
            parent_identity,
            output_identity,
            output,
            limits,
            deadline,
        })
    }
    /// Path reserved exclusively for this private proof output.
    #[must_use]
    pub fn output_path(&self) -> &Path {
        &self.path
    }
    fn custody(&self) -> StorageResult<()> {
        tick(self.deadline)?;
        if !self
            .parent_identity
            .same_directory(&directory(&self.parent)?)
            || !self.output_identity.same_inode(&regular(&self.path, true)?)
            || !self
                .output_identity
                .same_inode(&Identity::from(&self.output.metadata().map_err(io)?))
        {
            return Err(invalid());
        }
        Ok(())
    }
}
struct Writer<'a> {
    file: &'a mut File,
    hash: Sha256,
    bytes: u64,
    maximum: u64,
    deadline: Instant,
}
impl Write for Writer<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if Instant::now() >= self.deadline
            || self
                .bytes
                .checked_add(bytes.len() as u64)
                .is_none_or(|n| n > self.maximum)
        {
            return Err(std::io::Error::other("native proof bound exhausted"));
        }
        self.file.write_all(bytes)?;
        self.hash.update(bytes);
        self.bytes += bytes.len() as u64;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}
fn line(writer: &mut Writer<'_>, value: &impl Serialize) -> StorageResult<()> {
    serde_json::to_writer(&mut *writer, value).map_err(io)?;
    writer.write_all(b"\n").map_err(io)
}

/// Compare every native table/row with an immutable closed SQLite ledger and stream
/// lossless tagged payloads.
///
/// Requires actual local native pause support. The caller supplies the exact already-
/// reconciled baseline/report bindings.
#[expect(
    clippy::too_many_arguments,
    reason = "Keep the public capture interface with distinct immutable ledger and source bindings."
)]
pub async fn capture(
    client: &StorageClient,
    request: Request,
    ledger: &Path,
    space: &str,
    epoch: &str,
    journal: &str,
    ledger_sha: &str,
    bindings_sha: &str,
    tables: &BTreeSet<String>,
    native_sha: &str,
) -> StorageResult<Receipt> {
    let deadline = request.deadline;
    tokio::time::timeout_at(
        tokio::time::Instant::from_std(deadline),
        capture_inner(
            client,
            request,
            ledger,
            space,
            epoch,
            journal,
            ledger_sha,
            bindings_sha,
            tables,
            native_sha,
        ),
    )
    .await
    .map_err(|_| invalid())?
}
#[expect(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    reason = "Keep the ordered pause, ledger verification, complete capture and final custody checks together."
)]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Preserve the original client and guard lifetime through this operation and its teardown."
)]
async fn capture_inner(
    client: &StorageClient,
    mut request: Request,
    ledger: &Path,
    space: &str,
    epoch: &str,
    journal: &str,
    ledger_sha: &str,
    bindings_sha: &str,
    tables: &BTreeSet<String>,
    native_sha: &str,
) -> StorageResult<Receipt> {
    request.custody()?;
    // The gate is not installed for remote or embedded backends. None is refusal.
    let _pause = client
        .pause_native_background(request.deadline)
        .await?
        .ok_or_else(invalid)?;
    if tables.len() > request.limits.tables {
        return Err(invalid());
    }
    client.verify_journal_identity().await?;
    let canonical = crate::canonical_commit::CanonicalRepository::new(client.clone());
    if client.erasure_journal()?.identity() != journal
        || canonical.observe_epoch(space).await?.as_deref() != Some(epoch)
        || client
            .list_tables()
            .await?
            .into_iter()
            .collect::<BTreeSet<_>>()
            != *tables
    {
        return Err(invalid());
    }
    let ledger_identity = regular(ledger, false)?;
    let mut held = open_read(ledger)?;
    if Identity::from(&held.metadata().map_err(io)?) != ledger_identity
        || file_hash(&mut held, request.limits.ledger_bytes, request.deadline)? != ledger_sha
        || regular(ledger, false)? != ledger_identity
        || Identity::from(&held.metadata().map_err(io)?) != ledger_identity
    {
        return Err(invalid());
    }
    no_sidecars(ledger)?;
    let mut db = Connection::open_with_flags(
        ledger,
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_NOFOLLOW
            | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(io)?;
    db.execute_batch("PRAGMA query_only=ON; PRAGMA cache_size=-8192;")
        .map_err(io)?;
    if regular(ledger, false)? != ledger_identity {
        return Err(invalid());
    }
    let expected_rows: u64 = db
        .query_row("SELECT count(*) FROM expected", [], |r| r.get(0))
        .map_err(io)?;
    if expected_rows > request.limits.rows {
        return Err(invalid());
    }
    let mut writer = Writer {
        file: &mut request.output,
        hash: Sha256::new(),
        bytes: 0,
        maximum: request.limits.output_bytes,
        deadline: request.deadline,
    };
    line(
        &mut writer,
        &serde_json::json!({"kind":"header","format":"recall-maintenance-native-proof-v1","capture_point":"exclusive_local_native_pause_before_outer_persist","space_id":space,"expected_epoch":epoch,"journal_identity":journal,"ledger_sha256":ledger_sha,"bindings_sha256":bindings_sha,"native_rows_sha256":native_sha,"limits":request.limits}),
    )?;
    let mut hash = Sha256::new();
    let mut rows = 0u64;
    let mut nodes = 0u64;
    for table in tables {
        tick(request.deadline)?;
        hash.update(serde_json::to_vec(&serde_json::json!(["table", table])).map_err(io)?);
        hash.update(b"\n");
        let expected: u64 = db
            .query_row("SELECT count(*) FROM expected WHERE t=?", [table], |r| {
                r.get(0)
            })
            .map_err(io)?;
        line(
            &mut writer,
            &serde_json::json!({"kind":"table","table":table,"rows":expected}),
        )?;
        let count = capture_table(
            client,
            &mut db,
            table,
            &mut writer,
            &mut hash,
            &mut nodes,
            &request.limits,
            request.deadline,
        )
        .await?;
        if count != expected {
            return Err(invalid());
        }
        rows = rows.checked_add(count).ok_or_else(invalid)?;
        if rows > request.limits.rows {
            return Err(invalid());
        }
    }
    if rows != expected_rows || hex::encode(hash.finalize()) != native_sha {
        return Err(invalid());
    }
    db.close().map_err(|(_, e)| io(e))?;
    no_sidecars(ledger)?;
    if regular(ledger, false)? != ledger_identity
        || Identity::from(&held.metadata().map_err(io)?) != ledger_identity
        || file_hash(&mut held, request.limits.ledger_bytes, request.deadline)? != ledger_sha
        || regular(ledger, false)? != ledger_identity
        || Identity::from(&held.metadata().map_err(io)?) != ledger_identity
    {
        return Err(invalid());
    }
    if client
        .list_tables()
        .await?
        .into_iter()
        .collect::<BTreeSet<_>>()
        != *tables
        || canonical.observe_epoch(space).await?.as_deref() != Some(epoch)
    {
        return Err(invalid());
    }
    client.verify_journal_identity().await?;
    line(
        &mut writer,
        &serde_json::json!({"kind":"complete","rows":rows,"tables":tables.len(),"value_nodes":nodes,"native_rows_sha256":native_sha,"post_close_census":false}),
    )?;
    writer.flush().map_err(io)?;
    writer.file.sync_all().map_err(io)?;
    let bytes = writer.bytes;
    let sha256 = hex::encode(writer.hash.finalize());
    request.custody()?;
    let closed = regular(&request.path, true)?;
    if closed.size != bytes
        || file_hash(&mut request.output, bytes, request.deadline)? != sha256
        || regular(&request.path, true)? != closed
    {
        return Err(invalid());
    }
    crate::durability_io::sync_directory(&request.parent)?;
    tick(request.deadline)?;
    Ok(Receipt {
        format: "recall-maintenance-native-proof-v1".into(),
        capture_point: "exclusive_local_native_pause_before_outer_persist".into(),
        sha256,
        bytes,
        rows,
        tables: tables.len(),
        ledger_sha256: ledger_sha.into(),
        bindings_sha256: bindings_sha.into(),
        native_rows_sha256: native_sha.into(),
        expected_epoch: epoch.into(),
        journal_identity: journal.into(),
    })
}
#[expect(
    clippy::too_many_arguments,
    reason = "Keep row and byte budgets explicit alongside the source table and ledger."
)]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "Connection is Send but not Sync; the exclusive borrow keeps the capture future Send across awaits."
)]
async fn capture_table(
    client: &StorageClient,
    db: &mut Connection,
    table: &str,
    writer: &mut Writer<'_>,
    hash: &mut Sha256,
    nodes: &mut u64,
    limits: &Limits,
    deadline: Instant,
) -> StorageResult<u64> {
    let mut cursor: Option<Thing> = None;
    let mut count = 0u64;
    loop {
        tick(deadline)?;
        let page = crate::table_keyset_page::page(
            client,
            table,
            "id AS cursor,type::string(id) AS id,crypto::sha256(type::string($this)) AS sha256,$this AS record",
            cursor.as_ref(),
            limits.page_rows,
        )
        .await?;
        if page.len() > limits.page_rows {
            return Err(invalid());
        }
        if page.is_empty() {
            break;
        }
        for row in page.0 {
            tick(deadline)?;
            let Value::Object(mut fields) = row else {
                return Err(invalid());
            };
            let Some(Value::Thing(next)) = fields.remove("cursor") else {
                return Err(invalid());
            };
            let Some(Value::Strand(id)) = fields.remove("id") else {
                return Err(invalid());
            };
            let Some(Value::Strand(sha)) = fields.remove("sha256") else {
                return Err(invalid());
            };
            let Some(record @ Value::Object(_)) = fields.remove("record") else {
                return Err(invalid());
            };
            let Value::Object(object) = &record else {
                return Err(invalid());
            };
            if !fields.is_empty()
                || next.tb != table
                || next.to_string() != id.0
                || object.get("id") != Some(&Value::Thing(next.clone()))
                || cursor.as_ref().is_some_and(|prior| prior >= &next)
            {
                return Err(invalid());
            }
            let expected: String = db
                .query_row(
                    "SELECT h FROM expected WHERE t=? AND k=?",
                    rusqlite::params![table, id.0],
                    |r| r.get(0),
                )
                .map_err(io)?;
            if expected != sha.0 {
                return Err(invalid());
            }
            let (tagged, charged) =
                crate::snapshot_inspection::tag_physical_row(&record, limits.row_value_nodes)?;
            *nodes = nodes.checked_add(charged as u64).ok_or_else(invalid)?;
            count += 1;
            if *nodes > limits.value_nodes || count > limits.rows {
                return Err(invalid());
            }
            hash.update(serde_json::to_vec(&serde_json::json!([table, id.0, sha.0])).map_err(io)?);
            hash.update(b"\n");
            line(
                writer,
                &serde_json::json!({"kind":"row","table":table,"id":id.0,"native_sha256":sha.0,"record":tagged}),
            )?;
            cursor = Some(next);
        }
    }
    Ok(count)
}

/// Verify an already produced private output against the storage-owned receipt.
/// This reads only the closed proof file; it never reopens live native rows.
pub fn verify_output(path: &Path, receipt: &Receipt, deadline: Instant) -> StorageResult<()> {
    let before = regular(path, true)?;
    let mut file = open_read(path)?;
    if before.size != receipt.bytes
        || Identity::from(&file.metadata().map_err(io)?) != before
        || file_hash(&mut file, receipt.bytes, deadline)? != receipt.sha256
        || regular(path, true)? != before
        || Identity::from(&file.metadata().map_err(io)?) != before
    {
        return Err(invalid());
    }
    Ok(())
}

#[cfg(test)]
#[path = "baseline_physical_proof_tests.rs"]
mod tests;
