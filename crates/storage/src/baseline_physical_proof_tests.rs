//! Synthetic real native gate/closed-ledger/full-table capture and refusal controls.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use super::*;
use std::os::unix::fs::PermissionsExt;
use std::time::Duration;
fn private_tempdir() -> tempfile::TempDir {
    let temp = tempfile::Builder::new()
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    assert_eq!(
        std::fs::symlink_metadata(temp.path())
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o700
    );
    assert!(directory(&temp.path().canonicalize().unwrap()).is_ok());
    temp
}
fn limits() -> Limits {
    Limits {
        rows: 1000,
        tables: 100,
        value_nodes: 100_000,
        row_value_nodes: 10_000,
        output_bytes: 1_000_000,
        ledger_bytes: 1_000_000,
        page_rows: 1,
    }
}
fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(10)
}
async fn ledger(client: &StorageClient, path: &Path) -> (BTreeSet<String>, String, String) {
    #[derive(Deserialize)]
    struct Row {
        id: String,
        sha256: String,
    }
    let tables = client
        .list_tables()
        .await
        .unwrap()
        .into_iter()
        .collect::<BTreeSet<_>>();
    {
        use std::os::unix::fs::OpenOptionsExt;
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
            .unwrap();
    }
    let db = Connection::open(path).unwrap();
    db.execute_batch("PRAGMA journal_mode=DELETE;CREATE TABLE expected(t TEXT NOT NULL,k TEXT NOT NULL,h TEXT NOT NULL,seq INTEGER NOT NULL,PRIMARY KEY(t,k),UNIQUE(t,seq));").unwrap();
    let mut hash = Sha256::new();
    for table in &tables {
        hash.update(serde_json::to_vec(&serde_json::json!(["table", table])).unwrap());
        hash.update(b"\n");
        let mut response=client.query_bind_checked("SELECT type::string(id) AS id,crypto::sha256(type::string($this)) AS sha256 FROM type::table($table) ORDER BY id",crate::bindings!{"table"=>table.clone()}).await.unwrap();
        let rows: Vec<Row> = response.take(0).unwrap();
        for (i, row) in rows.iter().enumerate() {
            db.execute(
                "INSERT INTO expected VALUES(?,?,?,?)",
                rusqlite::params![table, row.id, row.sha256, i64::try_from(i).unwrap()],
            )
            .unwrap();
            hash.update(
                serde_json::to_vec(&serde_json::json!([table, row.id, row.sha256])).unwrap(),
            );
            hash.update(b"\n");
        }
    }
    db.close().unwrap();
    File::open(path).unwrap().sync_all().unwrap();
    let sha = file_hash(&mut open_read(path).unwrap(), 1_000_000, deadline()).unwrap();
    (tables, hex::encode(hash.finalize()), sha)
}
async fn native(root: &Path) -> StorageClient {
    let client = StorageClient::new_with_durability(
        crate::StorageConfig {
            database: format!("proof_{}", uuid::Uuid::new_v4().simple()),
            ..Default::default()
        },
        None,
        Some(root.join("journal")),
    )
    .await
    .unwrap();
    assert!(client.list_tables().await.unwrap().is_empty());
    client
}
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn native_proof_captures_empty_private_tables_and_typed_payload_at_real_pause() {
    let temp = private_tempdir();
    let root = temp.path().canonicalize().unwrap();
    let client = native(&root).await;
    let output = root.join("proof.jsonl");
    let output_read = output.clone();
    let receipt=client.with_transfer_barrier(&"a".repeat(64),move|exclusive|async move{
        exclusive.initialize_journal_identity().await?;
        exclusive.verify_journal_identity().await?;
        exclusive.query_checked("CREATE canonical_epoch:fixture SET space_id='fixture',epoch='same';DEFINE TABLE proof_empty SCHEMALESS;CREATE source_erasure_membership:synthetic SET retained='PRIVATE';CREATE proof_rows:one SET n=-0.0f,uuid=u'00000000-0000-4000-8000-000000000001',text='00000000-0000-4000-8000-000000000001';").await?;
        let ledger_path=root.join("closed.sqlite");let(tables,native_sha,sha)=ledger(&exclusive,&ledger_path).await;let journal=exclusive.erasure_journal()?.identity().to_owned();
        let before=crate::canonical_commit::CanonicalRepository::new(exclusive.clone()).observe_epoch("fixture").await?;
        let request=Request::prepare(&output,limits(),deadline())?;
        {
            use std::os::unix::fs::DirBuilderExt;
            std::fs::DirBuilder::new().mode(0o700).create(root.join("owned-scratch")).unwrap();
        }
        assert!(request.custody().is_ok(), "owned subdirectory creation preserves parent identity");
        let receipt=capture(&exclusive,request,&ledger_path,"fixture","same",&journal,&sha,&"b".repeat(64),&tables,&native_sha).await?;
        assert_eq!(before,crate::canonical_commit::CanonicalRepository::new(exclusive.clone()).observe_epoch("fixture").await?);assert_eq!(file_hash(&mut open_read(&ledger_path)?,1_000_000,deadline())?,sha);
        let (after_tables,after_native,after_sha)=ledger(&exclusive,&root.join("after.sqlite")).await;assert_eq!(after_tables,tables);assert_eq!(after_native,native_sha);assert_eq!(after_sha,sha);
        Ok(receipt)
    }).await.unwrap();
    verify_output(&output_read, &receipt, deadline()).unwrap();
    let text = std::fs::read_to_string(&output_read).unwrap();
    let lines: Vec<serde_json::Value> = text
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert!(lines
        .iter()
        .any(|r| r["kind"] == "table" && r["table"] == "proof_empty" && r["rows"] == 0));
    assert!(lines
        .iter()
        .any(|r| r["kind"] == "row" && r["table"] == "source_erasure_membership"));
    let value = lines
        .iter()
        .find(|r| r["kind"] == "row" && r["table"] == "proof_rows")
        .unwrap()
        .to_string();
    assert!(value.contains("8000000000000000"));
    assert!(value.contains("\"uuid\""));
    assert!(value.contains("\"string\""));
    assert_eq!(lines.last().unwrap()["post_close_census"], false);
    assert_eq!(
        receipt.capture_point,
        "exclusive_local_native_pause_before_outer_persist"
    );
    assert_eq!(regular(&output_read, true).unwrap().mode & 0o777, 0o600);
}
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn native_proof_refuses_missing_gate_stale_rows_and_unsafe_or_bounded_output() {
    use std::os::unix::fs::symlink;
    let temp = private_tempdir();
    let root = temp.path().canonicalize().unwrap();
    let existing = root.join("existing");
    std::fs::write(&existing, b"retained").unwrap();
    assert!(Request::prepare(&existing, limits(), deadline()).is_err());
    let alias = root.join("alias");
    symlink(&existing, &alias).unwrap();
    assert!(Request::prepare(&alias, limits(), deadline()).is_err());
    assert_eq!(std::fs::read(&existing).unwrap(), b"retained");
    assert!(Request::prepare(&root.join("expired"), limits(), Instant::now()).is_err());
    assert!(!root.join("expired").exists());
    // A real replacement or alias of the parent still refuses, even when the
    // original open output descriptor continues to point at the same file.
    let parent = root.join("parent");
    {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&parent)
            .unwrap();
    }
    let request = Request::prepare(&parent.join("proof"), limits(), deadline()).unwrap();
    assert!(request.custody().is_ok());
    let retained = root.join("retained-parent");
    std::fs::rename(&parent, &retained).unwrap();
    {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&parent)
            .unwrap();
    }
    assert!(request.custody().is_err(), "different parent inode refuses");
    std::fs::remove_dir(&parent).unwrap();
    symlink(&retained, &parent).unwrap();
    assert!(request.custody().is_err(), "parent alias refuses");
    assert_eq!(std::fs::read(retained.join("proof")).unwrap(), b"");
    let linked = Request::prepare(&root.join("single-link"), limits(), deadline()).unwrap();
    assert!(linked.custody().is_ok());
    std::fs::hard_link(root.join("single-link"), root.join("extra-link")).unwrap();
    assert!(
        linked.custody().is_err(),
        "regular file must remain single-link"
    );
    let embedded = StorageClient::new_embedded().await.unwrap();
    let missing = root.join("no-gate");
    embedded
        .with_transfer_barrier(&"a".repeat(64), move |exclusive| async move {
            let request = Request::prepare(&missing, limits(), deadline())?;
            assert!(capture(
                &exclusive,
                request,
                &missing.with_extension("absent"),
                "fixture",
                "same",
                "journal",
                &"b".repeat(64),
                &"c".repeat(64),
                &BTreeSet::new(),
                &"d".repeat(64)
            )
            .await
            .is_err());
            Ok(())
        })
        .await
        .unwrap();
    for changed in [false, true] {
        let dir = root.join(if changed { "changed" } else { "bounded" });
        {
            use std::os::unix::fs::DirBuilderExt;
            std::fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
        }
        let client = native(&dir).await;
        client.with_transfer_barrier(&"a".repeat(64),move|exclusive|async move{
            exclusive.initialize_journal_identity().await?;
            exclusive.verify_journal_identity().await?;
            exclusive.query_checked("CREATE canonical_epoch:fixture SET space_id='fixture',epoch='same';CREATE proof_rows:one SET value='before';").await?;
            let path=dir.join("closed.sqlite");let(tables,native_sha,sha)=ledger(&exclusive,&path).await;let journal=exclusive.erasure_journal()?.identity().to_owned();
            if changed {exclusive.query_checked("UPDATE proof_rows:one SET value='same-epoch-change'").await?;}
            let mut selected=limits();if !changed{selected.output_bytes=1;}
            let request=Request::prepare(&dir.join("proof"),selected,deadline())?;
            assert!(capture(&exclusive,request,&path,"fixture","same",&journal,&sha,&"b".repeat(64),&tables,&native_sha).await.is_err());
            assert_eq!(crate::canonical_commit::CanonicalRepository::new(exclusive).observe_epoch("fixture").await?,Some("same".into()));Ok(())
        }).await.unwrap();
    }
}
