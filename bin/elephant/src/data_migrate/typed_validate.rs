//! Values-free diagnosis of every row in an immutable preservation-plan spool.
//! This does not open a target or establish cross-row migration acceptance.

use anyhow::{ensure, Context};
use clap::{Args, Parser, Subcommand};
use elephant_storage::transfer_batch::{
    strict_json, TransferFailureStage, TransferInspection, TransferMismatchKind, MAX_ROW_BYTES,
};
use rusqlite::{Connection, OptionalExtension};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

#[path = "typed_validate_preservation.rs"]
mod preservation;

const MAX_PLAN_BYTES: u64 = 1024 * 1024;
const MAX_FIELD_CATEGORIES: usize = 4096;
const LEGACY_EMPTY_TABLES: &[&str] = &[
    "knowledge_view",
    "knowledge_view_definition",
    "knowledge_view_dependency",
    "knowledge_view_revision",
    "rel_evidence",
    "source_watch",
    "source_watch_check",
];

#[derive(Args, Debug)]
pub struct ValidateArgs {
    /// Original immutable preservation plan; inventory.sqlite must be beside it.
    #[arg(long)]
    preservation_plan: PathBuf,
    /// Expected SHA-256 of the original plan, supplied independently.
    #[arg(long)]
    plan_sha256: String,
    /// Original snapshot, read sequentially to verify its binding.
    #[arg(long)]
    snapshot: PathBuf,
    /// Expected SHA-256 of the original snapshot, supplied independently.
    #[arg(long)]
    snapshot_sha256: String,
    /// Also inspect actual single-row paired preservation preparation (v2 report).
    #[arg(long)]
    paired_preservation: bool,
    /// Original space-create request. Runs the collect-all historical adoption
    /// preflight that import uses: every group, revision rule and lineage.
    #[arg(long, requires = "adoption_scratch")]
    historical_config: Option<PathBuf>,
    /// New scratch directory for the preflight ledger and membership index.
    /// Never a migration target.
    #[arg(long)]
    adoption_scratch: Option<PathBuf>,
}

#[derive(Default, Serialize)]
struct TableReport {
    declarations: u64,
    declared_rows: u64,
    scanned: u64,
    accepted: u64,
    rejected: u64,
    equivalence_checked: u64,
    equivalence_unavailable: u64,
    validated_global: u64,
    mismatch_rows: u64,
    failures: BTreeMap<TransferFailureStage, u64>,
    input_failures: BTreeMap<&'static str, u64>,
    // Counts are differing occurrences; mismatch_rows counts affected rows.
    mismatches: BTreeMap<String, BTreeMap<TransferMismatchKind, u64>>,
}

#[derive(Serialize)]
struct Report {
    format: &'static str,
    status: &'static str,
    coverage: &'static str,
    migration_acceptance: bool,
    not_evaluated: Vec<&'static str>,
    bindings: Option<Bindings>,
    structural_failures: BTreeSet<&'static str>,
    declared_tables: u64,
    declared_rows: u64,
    inventory_rows: u64,
    raw_rows: u64,
    scanned: u64,
    accepted: u64,
    rejected: u64,
    tables: BTreeMap<&'static str, TableReport>,
    #[serde(skip_serializing_if = "Option::is_none")]
    preservation: Option<preservation::Coverage>,
    #[serde(skip_serializing_if = "Option::is_none")]
    historical_adoption: Option<super::historical_adopt::preflight::AdoptionPreflight>,
}

#[derive(Serialize)]
struct Bindings {
    plan_sha256: String,
    plan_bytes: u64,
    snapshot_sha256: String,
    snapshot_bytes: u64,
    inventory_sha256: String,
    inventory_bytes: u64,
    plan_id: String,
}

impl Report {
    fn new() -> Self {
        Self {
            format: "recall-typed-transfer-diagnosis-v1",
            status: "incomplete",
            coverage: "bound_importer_input_not_independent_snapshot_parse",
            migration_acceptance: false,
            not_evaluated: vec![
                "entity_embedding_metadata",
                "cross_row_references_and_authority",
                "hot_cold_identity_collisions",
                "embedding_partition_uniqueness",
                "media_availability_and_archive_totals",
                "runtime_requirements_and_adoption",
                "target_admission_and_writes",
            ],
            bindings: None,
            structural_failures: BTreeSet::new(),
            declared_tables: 0,
            declared_rows: 0,
            inventory_rows: 0,
            raw_rows: 0,
            scanned: 0,
            accepted: 0,
            rejected: 0,
            tables: BTreeMap::new(),
            preservation: None,
            historical_adoption: None,
        }
    }

    fn finish(&mut self) {
        if self.scanned != self.raw_rows
            || self.scanned != self.declared_rows
            || self.inventory_rows != self.raw_rows
            || self.accepted + self.rejected != self.scanned
        {
            self.structural_failures.insert("coverage_counts_differ");
        }
        self.status = if !self.structural_failures.is_empty() {
            "incomplete"
        } else if self.rejected != 0 {
            "complete_with_diagnostics"
        } else {
            "complete_without_row_diagnostics"
        };
        if let Some(adoption) = &self.historical_adoption {
            if adoption.status == "incomplete" {
                self.structural_failures
                    .insert("historical_adoption_preflight_incomplete");
                self.status = "incomplete";
            } else if adoption.status != "clean"
                && self.status == "complete_without_row_diagnostics"
            {
                self.status = "complete_with_diagnostics";
            }
        }
        if let Some(coverage) = &mut self.preservation {
            if !coverage.finish(self.status, self.scanned) {
                self.structural_failures.insert("coverage_counts_differ");
                self.status = "incomplete";
            } else if self.status == "complete_without_row_diagnostics" && coverage.has_refusals() {
                self.status = "complete_with_diagnostics";
            }
        }
    }
}

#[derive(Parser)]
#[command(name = "meerkat-recall")]
struct DiagnosticCli {
    #[command(subcommand)]
    command: DiagnosticCommand,
}

#[derive(Subcommand)]
enum DiagnosticCommand {
    DataMigrateValidate(ValidateArgs),
}

/// Select diagnostics before tracing, runtime or global API argument parsing.
/// Parsing failures have only a fixed report, never clap's input-bearing errors.
pub fn dispatch(args: Vec<std::ffi::OsString>) -> Option<std::process::ExitCode> {
    let report = diagnose_cli(args)?;
    let stdout = std::io::stdout();
    let mut output = stdout.lock();
    let clean = report.status == "complete_without_row_diagnostics";
    let written = serde_json::to_writer(&mut output, &report).is_ok() && writeln!(output).is_ok();
    Some(if clean && written {
        std::process::ExitCode::SUCCESS
    } else {
        std::process::ExitCode::FAILURE
    })
}

fn diagnose_cli(args: Vec<std::ffi::OsString>) -> Option<Report> {
    if !select_diagnostic(&args) {
        return None;
    }
    Some(if let Ok(cli) = DiagnosticCli::try_parse_from(args) {
        let DiagnosticCommand::DataMigrateValidate(args) = cli.command;
        // Also suppress any existing caller subscriber in direct/test use.
        tracing::subscriber::with_default(tracing::subscriber::NoSubscriber::default(), || {
            diagnose(&args)
        })
    } else {
        let mut report = Report::new();
        report
            .structural_failures
            .insert("invalid_diagnostic_arguments");
        report.finish();
        report
    })
}

fn select_diagnostic(args: &[std::ffi::OsString]) -> bool {
    let mut remaining = args.iter().skip(1);
    while let Some(arg) = remaining.next() {
        if arg == "--api-url" || arg == "--token" || arg == "--token-file" {
            // Consume known global option values, even when they spell the
            // diagnostic command. Stop inspecting after the root subcommand.
            remaining.next();
        } else if arg.to_str().is_some_and(|arg| {
            arg.starts_with("--api-url=")
                || arg.starts_with("--token=")
                || arg.starts_with("--token-file=")
                || matches!(arg, "--help" | "-h" | "--version" | "-V")
        }) {
            // This known global flag has no separate value to consume.
        } else if arg == "--" {
            return remaining
                .next()
                .is_some_and(|arg| arg == "data-migrate-validate");
        } else {
            return arg == "data-migrate-validate";
        }
    }
    false
}

fn diagnose(args: &ValidateArgs) -> Report {
    let mut report = Report::new();
    if args.paired_preservation {
        report.format = "recall-typed-transfer-diagnosis-v2";
        report.preservation = Some(preservation::Coverage::new());
    }
    if inspect_inputs(args, &mut report).is_err() {
        report
            .structural_failures
            .insert("input_or_spool_validation_failed");
    }
    report.finish();
    report
}

fn digest(value: &str) -> anyhow::Result<&str> {
    ensure!(
        value.len() == 64
            && value
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
        "invalid digest"
    );
    Ok(value)
}

fn plan_digest<'a>(plan: &'a serde_json::Value, key: &str) -> anyhow::Result<&'a str> {
    digest(plan[key].as_str().context("digest missing")?)
}

// Retain namespace/file identity as well as bytes. A replacement with identical
// bytes is still a changed observation. No input identity is printed.
#[derive(Debug, PartialEq, Eq)]
struct Identity {
    canonical: PathBuf,
    bytes: u64,
    modified: std::time::SystemTime,
    #[cfg(unix)]
    native: (u64, u64, i64, i64),
}

impl Identity {
    fn read(path: &Path) -> anyhow::Result<Self> {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;

        let metadata = std::fs::symlink_metadata(path)?;
        ensure!(
            metadata.file_type().is_file(),
            "input must be a regular file"
        );
        Ok(Self {
            canonical: path.canonicalize()?,
            bytes: metadata.len(),
            modified: metadata.modified()?,
            #[cfg(unix)]
            native: (
                metadata.dev(),
                metadata.ino(),
                metadata.ctime(),
                metadata.ctime_nsec(),
            ),
        })
    }

    fn verify(&self, path: &Path) -> anyhow::Result<()> {
        ensure!(*self == Self::read(path)?, "input identity changed");
        Ok(())
    }
}

fn inspect_inputs(args: &ValidateArgs, report: &mut Report) -> anyhow::Result<()> {
    digest(&args.plan_sha256)?;
    digest(&args.snapshot_sha256)?;
    let plan_identity = Identity::read(&args.preservation_plan)?;
    ensure!(plan_identity.bytes <= MAX_PLAN_BYTES, "plan bound exceeded");
    let mut raw = String::new();
    std::fs::File::open(&args.preservation_plan)?
        .take(MAX_PLAN_BYTES + 1)
        .read_to_string(&mut raw)?;
    ensure!(
        raw.len() as u64 == plan_identity.bytes && raw.len() as u64 <= MAX_PLAN_BYTES,
        "plan changed"
    );
    ensure!(
        hex::encode(Sha256::digest(raw.as_bytes())) == args.plan_sha256,
        "plan hash differs"
    );
    plan_identity.verify(&args.preservation_plan)?;
    let plan = strict_json(&raw)?;
    ensure!(
        plan["format"] == "recall-preservation-plan-v1"
            && plan["spool_schema"] == "recall-original-lexical-row-spool-v1"
            && plan["state"] == "offline_inventory_only"
            && plan["publication_certified"] == false
            && plan["canonical_hash_contract"]["id"] == "homecore-python-json-v1"
            && plan["snapshot_header"]["backend"] == "elephant-db"
            && plan["snapshot_header"]["version"].as_u64() == Some(1),
        "unsupported plan"
    );
    chrono::DateTime::parse_from_rfc3339(
        plan["snapshot_header"]["exported_at"]
            .as_str()
            .context("timestamp missing")?,
    )?;
    ensure!(
        plan["space_id"]
            .as_str()
            .is_some_and(|s| !s.trim().is_empty()),
        "space missing"
    );
    ensure!(
        plan_digest(&plan, "snapshot_sha256")? == args.snapshot_sha256,
        "snapshot binding differs"
    );
    let snapshot_identity = Identity::read(&args.snapshot)?;
    ensure!(
        plan["snapshot_bytes"].as_u64() == Some(snapshot_identity.bytes),
        "snapshot bytes differ"
    );
    ensure!(
        super::source_spool::file_sha(&args.snapshot)? == args.snapshot_sha256,
        "snapshot hash differs"
    );
    snapshot_identity.verify(&args.snapshot)?;
    let inventory = args
        .preservation_plan
        .parent()
        .context("plan parent missing")?
        .join("inventory.sqlite");
    let inventory_identity = Identity::read(&inventory)?;
    let inventory_sha256 = plan_digest(&plan, "inventory_sha256")?;
    ensure!(
        super::source_spool::file_sha(&inventory)? == inventory_sha256,
        "inventory hash differs"
    );
    inventory_identity.verify(&inventory)?;
    let db = super::source_spool::readonly(&inventory)?;
    validate_schema(&db)?;
    validate_metadata(&db, &plan)?;
    let tables: BTreeMap<String, u64> = serde_json::from_value(plan["tables"].clone())?;
    ensure!(tables.len() <= 128, "table declaration bound exceeded");
    report.bindings = Some(Bindings {
        plan_sha256: args.plan_sha256.clone(),
        plan_bytes: plan_identity.bytes,
        snapshot_sha256: args.snapshot_sha256.clone(),
        snapshot_bytes: snapshot_identity.bytes,
        inventory_sha256: inventory_sha256.into(),
        inventory_bytes: inventory_identity.bytes,
        plan_id: plan_digest(&plan, "plan_id")?.into(),
    });
    report.declared_tables = u64::try_from(tables.len())?;
    for (table, count) in &tables {
        report.declared_rows = report
            .declared_rows
            .checked_add(*count)
            .context("row count overflow")?;
        if table_category(table) == "unknown_table" {
            report
                .structural_failures
                .insert("unsupported_table_declaration");
        }
        let entry = report.tables.entry(table_category(table)).or_default();
        entry.declarations += 1;
        entry.declared_rows = entry
            .declared_rows
            .checked_add(*count)
            .context("row count overflow")?;
    }
    validate_census(&db, &tables, report)?;
    let paired_context = if args.paired_preservation {
        Some(preservation::BoundContext::from_plan(
            &plan,
            &args.snapshot_sha256,
            &args.plan_sha256,
        )?)
    } else {
        None
    };
    scan(&db, report, paired_context.as_ref())?;
    drop(db);
    if let (Some(config), Some(scratch)) = (&args.historical_config, &args.adoption_scratch) {
        // Same stages and shared rules as data-migrate import; no target, no model.
        std::fs::create_dir(scratch)?;
        let spool = super::source_spool::SourceSpool::open(
            &args.preservation_plan,
            &scratch.join("transfer.sqlite"),
        )?;
        report.historical_adoption = Some(super::historical_adopt::preflight_report(
            &spool,
            &args.preservation_plan,
            config,
            &scratch.join("adoption.sqlite"),
        ));
        report
            .not_evaluated
            .retain(|item| *item != "runtime_requirements_and_adoption");
        report.not_evaluated.push("runtime_requirements");
    }
    // Hash again after the complete scan, and check identity around each read.
    for (path, identity, sha) in [
        (
            args.preservation_plan.as_path(),
            &plan_identity,
            args.plan_sha256.as_str(),
        ),
        (
            args.snapshot.as_path(),
            &snapshot_identity,
            args.snapshot_sha256.as_str(),
        ),
        (inventory.as_path(), &inventory_identity, inventory_sha256),
    ] {
        identity.verify(path)?;
        ensure!(
            super::source_spool::file_sha(path)? == sha,
            "input changed during scan"
        );
        identity.verify(path)?;
    }
    // Includes the final rollback-journal and absent-sidecar checks.
    drop(super::source_spool::readonly(&inventory)?);
    Ok(())
}

fn table_category(table: &str) -> &'static str {
    super::SUPPORTED_TABLES
        .iter()
        .chain(LEGACY_EMPTY_TABLES)
        .copied()
        .find(|candidate| *candidate == table)
        .unwrap_or(if table == "migration_history" {
            "migration_history"
        } else {
            "unknown_table"
        })
}

fn validate_schema(db: &Connection) -> anyhow::Result<()> {
    for (name, expected) in [
        (
            "rows",
            vec![
                ("t", "TEXT", 1),
                ("k", "TEXT", 2),
                ("h", "TEXT", 0),
                ("space", "TEXT", 0),
                ("deleted", "INTEGER", 0),
            ],
        ),
        (
            "raw_rows",
            vec![
                ("t", "TEXT", 1),
                ("k", "TEXT", 2),
                ("lexical", "BLOB", 0),
                ("lexical_sha256", "TEXT", 0),
            ],
        ),
        ("metadata", vec![("k", "TEXT", 1), ("v", "TEXT", 0)]),
    ] {
        let kind: String =
            db.query_row("SELECT type FROM sqlite_schema WHERE name=?", [name], |r| {
                r.get(0)
            })?;
        ensure!(kind == "table", "spool relation must be a table");
        // The selected name is a fixed schema constant, never input text.
        let mut query = db.prepare(&format!("PRAGMA table_info({name})"))?;
        let actual = query
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, u32>(5)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        ensure!(
            actual.len() == expected.len()
                && actual
                    .iter()
                    .zip(&expected)
                    .all(|(a, e)| a.0 == e.0 && a.1 == e.1 && a.2 == e.2),
            "spool columns or primary key differ"
        );
        let primary: String = db.query_row(
            "SELECT name FROM pragma_index_list(?) WHERE origin='pk' AND [unique]=1 AND partial=0",
            [name],
            |r| r.get(0),
        )?;
        let mut index =
            db.prepare("SELECT name,coll FROM pragma_index_xinfo(?) WHERE key=1 ORDER BY seqno")?;
        let keys = index
            .query_map([primary], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        let expected_keys = expected
            .iter()
            .filter(|column| column.2 != 0)
            .map(|column| column.0)
            .collect::<Vec<_>>();
        ensure!(
            keys.len() == expected_keys.len()
                && keys
                    .iter()
                    .zip(expected_keys)
                    .all(|(actual, expected)| actual.0 == expected && actual.1 == "BINARY"),
            "primary key collation differs"
        );
    }
    let invalid: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM rows WHERE typeof(t)!='text' OR typeof(k)!='text' OR length(CAST(t AS BLOB))>? OR length(CAST(k AS BLOB))>? UNION ALL SELECT 1 FROM raw_rows WHERE typeof(t)!='text' OR typeof(k)!='text' OR length(CAST(t AS BLOB))>? OR length(CAST(k AS BLOB))>?)",
        [MAX_PLAN_BYTES, MAX_ROW_BYTES as u64, MAX_PLAN_BYTES, MAX_ROW_BYTES as u64], |r| r.get(0))?;
    ensure!(!invalid, "invalid spool key");
    Ok(())
}

fn validate_metadata(db: &Connection, plan: &serde_json::Value) -> anyhow::Result<()> {
    for key in [
        "format",
        "spool_schema",
        "canonical_hash_contract",
        "snapshot_header",
        "snapshot_sha256",
        "plan_id",
        "space_id",
        "tables",
    ] {
        let raw: String = db.query_row("SELECT CASE WHEN typeof(v)='text' AND length(CAST(v AS BLOB))<=?2 THEN v END FROM metadata WHERE k=?1", rusqlite::params![key, MAX_PLAN_BYTES], |r| r.get(0))?;
        ensure!(strict_json(&raw)? == plan[key], "metadata differs");
    }
    for key in [
        "source_space_id",
        "target_space_id",
        "operational_disposition",
        "operational_archive_inventory",
        "runtime_blockers",
        "runtime_requirements",
        "export_notes",
        "media_preservation",
        "reference_index",
        "identity_input",
        "idmap_sha256",
    ] {
        let raw: Option<String> = db.query_row("SELECT CASE WHEN typeof(v)='text' AND length(CAST(v AS BLOB))<=?2 THEN v END FROM metadata WHERE k=?1", rusqlite::params![key, MAX_PLAN_BYTES], |r| r.get(0)).optional()?;
        let value = raw.as_deref().map(strict_json).transpose()?;
        ensure!(
            value.as_ref() == plan.get(key),
            "metadata presence or value differs"
        );
    }
    Ok(())
}

fn validate_census(
    db: &Connection,
    tables: &BTreeMap<String, u64>,
    report: &mut Report,
) -> anyhow::Result<()> {
    report.inventory_rows = db.query_row("SELECT count(*) FROM rows", [], |r| r.get(0))?;
    report.raw_rows = db.query_row("SELECT count(*) FROM raw_rows", [], |r| r.get(0))?;
    let mut query = db.prepare("SELECT t,count(*) FROM rows GROUP BY t ORDER BY t")?;
    let mut observed = BTreeSet::new();
    for item in query.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, u64>(1)?)))? {
        let (table, count) = item?;
        if tables.get(&table) != Some(&count) {
            report
                .structural_failures
                .insert("declared_table_census_differs");
        }
        // Do not retain arbitrary undeclared table names.
        if tables.contains_key(&table) {
            observed.insert(table);
        }
    }
    if tables
        .iter()
        .any(|(table, count)| *count > 0 && !observed.contains(table))
    {
        report
            .structural_failures
            .insert("declared_table_census_differs");
    }
    let missing: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM rows r LEFT JOIN raw_rows x ON x.t=r.t AND x.k=r.k WHERE x.k IS NULL)", [], |r| r.get(0))?;
    let extra: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM raw_rows x LEFT JOIN rows r ON x.t=r.t AND x.k=r.k WHERE r.k IS NULL)", [], |r| r.get(0))?;
    if missing {
        report.structural_failures.insert("missing_lexical_rows");
    }
    if extra {
        report.structural_failures.insert("orphan_lexical_rows");
    }
    Ok(())
}

// Keep input custody, strict accounting and paired stage accounting in one ordered row walk.
#[allow(clippy::too_many_lines)]
fn scan(
    db: &Connection,
    report: &mut Report,
    paired_context: Option<&preservation::BoundContext>,
) -> anyhow::Result<()> {
    // CASE enforces the byte bound inside SQLite before a payload crosses the
    // driver boundary. Iterate raw_rows so an orphan still gets diagnosed.
    let mut query = db.prepare("SELECT x.t,x.k,typeof(x.lexical),length(CAST(x.lexical AS BLOB)),CASE WHEN length(CAST(x.lexical AS BLOB))<=? THEN x.lexical END,CASE WHEN typeof(x.lexical_sha256)='text' AND length(CAST(x.lexical_sha256 AS BLOB))=64 THEN x.lexical_sha256 END,CASE WHEN typeof(r.h)='text' AND length(CAST(r.h AS BLOB))=64 THEN r.h END,CASE WHEN typeof(r.space)='text' AND length(CAST(r.space AS BLOB))<=? THEN r.space END FROM raw_rows x LEFT JOIN rows r ON r.t=x.t AND r.k=x.k ORDER BY x.t,x.k")?;
    let mut rows = query.query([MAX_ROW_BYTES as u64, MAX_ROW_BYTES as u64])?;
    while let Some(row) = rows.next()? {
        report.scanned += 1;
        let table: String = row.get(0)?;
        let category = table_category(&table);
        let entry = report.tables.entry(category).or_default();
        entry.scanned += 1;
        let size: Option<u64> = row.get(3)?;
        if size.is_some_and(|size| size > MAX_ROW_BYTES as u64) {
            *entry
                .failures
                .entry(TransferFailureStage::RowTooLarge)
                .or_default() += 1;
            entry.equivalence_unavailable += 1;
            entry.rejected += 1;
            report.rejected += 1;
            if let Some(coverage) = &mut report.preservation {
                coverage.invalid(category);
            }
            continue;
        }
        let kind: String = row.get(2)?;
        if kind != "blob" {
            *entry.input_failures.entry("lexical_not_blob").or_default() += 1;
            entry.rejected += 1;
            entry.equivalence_unavailable += 1;
            report.rejected += 1;
            report.structural_failures.insert("lexical_binding_failed");
            if let Some(coverage) = &mut report.preservation {
                coverage.invalid(category);
            }
            continue;
        }
        let bytes: Vec<u8> = row.get(4)?;
        let sha: Option<String> = row.get(5)?;
        let original_sha: Option<String> = row.get(6)?;
        let lexical_valid = sha.as_deref() == Some(hex::encode(Sha256::digest(&bytes)).as_str());
        if !lexical_valid {
            *entry
                .input_failures
                .entry("lexical_hash_differs")
                .or_default() += 1;
        }
        let original_valid = original_sha
            .as_deref()
            .is_some_and(|sha| digest(sha).is_ok());
        if !original_valid {
            *entry
                .input_failures
                .entry("original_hash_missing_or_invalid")
                .or_default() += 1;
        }
        let mut input_valid = lexical_valid && original_valid;
        let Ok(raw) = std::str::from_utf8(&bytes) else {
            *entry.input_failures.entry("lexical_not_utf8").or_default() += 1;
            entry.equivalence_unavailable += 1;
            entry.rejected += 1;
            report.rejected += 1;
            report.structural_failures.insert("lexical_binding_failed");
            if let Some(coverage) = &mut report.preservation {
                coverage.invalid(category);
            }
            continue;
        };
        let json_valid = if let Ok(value) = strict_json(raw) {
            let id: String = row.get(1)?;
            let space: Option<String> = row.get(7)?;
            if value["id"].as_str() != Some(id.as_str())
                || (table != "migration_history"
                    && (value["space_id"].as_str() != space.as_deref()
                        || space.as_deref().is_none_or(|s| s.trim().is_empty())))
            {
                *entry
                    .input_failures
                    .entry("indexed_identity_or_space_differs")
                    .or_default() += 1;
                input_valid = false;
            }
            true
        } else {
            false
        };
        if !input_valid {
            report.structural_failures.insert("lexical_binding_failed");
        }
        if let Some(coverage) = &mut report.preservation {
            if input_valid && json_valid {
                coverage.inspect(
                    category,
                    raw,
                    paired_context.context("paired context missing")?,
                );
            } else {
                coverage.invalid(category);
            }
        }
        let inspection = super::source_spool::inspect_typed(&table, raw);
        let accepted = input_valid && inspection.accepted;
        if accepted {
            report.accepted += 1;
            entry.accepted += 1;
        } else {
            report.rejected += 1;
            entry.rejected += 1;
        }
        if !aggregate(entry, inspection, table == "migration_history") {
            report
                .structural_failures
                .insert("field_category_bound_exceeded");
        }
    }
    Ok(())
}

fn aggregate(entry: &mut TableReport, inspection: TransferInspection, global: bool) -> bool {
    if inspection.equivalence_checked {
        entry.equivalence_checked += 1;
    } else if global && inspection.accepted {
        entry.validated_global += 1;
    } else {
        entry.equivalence_unavailable += 1;
    }
    if !inspection.mismatches.is_empty() {
        entry.mismatch_rows += 1;
    }
    for failure in inspection.failures {
        *entry.failures.entry(failure).or_default() += 1;
    }
    for (field, counts) in inspection.mismatches {
        if entry.mismatches.len() == MAX_FIELD_CATEGORIES && !entry.mismatches.contains_key(&field)
        {
            return false;
        }
        let category = entry.mismatches.entry(field).or_default();
        for (kind, count) in counts {
            *category.entry(kind).or_default() += count;
        }
    }
    true
}

#[cfg(test)]
#[path = "typed_validate_tests.rs"]
mod tests;
