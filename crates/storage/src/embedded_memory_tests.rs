//! Measure each phase in a fresh process so other tests cannot raise its high-water mark.
use super::*;

const PHASE: &str = "RECALL_TEST_CHECKPOINT_MEMORY_PHASE";
const ROOT: &str = "RECALL_TEST_CHECKPOINT_MEMORY_ROOT";
const PAYLOAD_KIB: u64 = 24 * 1024;
const ROW_KIB: u64 = 32;
const ROWS_PER_BATCH: u64 = 1024 / ROW_KIB;
const RSS_SLACK_KIB: u64 = 12 * 1024;

fn memory_kib(field: &str) -> u64 {
    fs::read_to_string("/proc/self/status")
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix(field))
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap()
}

async fn exercise(root: &Path, phase: &str) {
    let initial = memory_kib("VmRSS:");
    let client = open(root).await;
    assert!(client.recovery_status().ready);
    let store = client.embedded_store().unwrap();
    let body = "x".repeat(usize::try_from(ROW_KIB * 1024).unwrap());
    if phase == "checkpoint" {
        // Small transactions keep seeding cost independent of the checkpoint size.
        for batch in 0..PAYLOAD_KIB / 1024 {
            store
                .mutate(|tx| {
                    for index in 0..ROWS_PER_BATCH {
                        tx.upsert_extension_row(
                            "durability_probe",
                            serde_json::json!({
                                "id": format!("durability_probe:{}", batch * ROWS_PER_BATCH + index),
                                "space_id": "quiet-named-space", "body": body,
                                "escaped": "café\n\"a\\b\""
                            }),
                        )?;
                    }
                    Ok(())
                })
                .await
                .unwrap();
        }
        let mut floors = [0; 3];
        for floor in &mut floors {
            store.checkpoint().await.unwrap();
            *floor = memory_kib("VmRSS:");
            eprintln!("checkpoint floor KiB {floor}");
        }
        assert!(
            floors[2] <= floors[0] + RSS_SLACK_KIB,
            "RSS grew across identical checkpoints: {floors:?} KiB"
        );
    }
    let last_key = format!("durability_probe:{}", PAYLOAD_KIB / ROW_KIB - 1);
    let row = store
        .extension_row_by_key("durability_probe", &last_key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row["body"], body);
    assert_eq!(row["escaped"], "café\n\"a\\b\"");
    if phase == "clean" {
        for index in 0..4 {
            store
                .create(entity(&format!("journal entry {index}")))
                .await
                .unwrap();
        }
    }
    if phase == "replay" {
        assert_eq!(store.scan::<Entity>().await.unwrap().len(), 4);
    }
    drop(client);
    let peak = memory_kib("VmHWM:").saturating_sub(initial);
    eprintln!(
        "{phase} peak increase KiB {peak}, current KiB {}",
        memory_kib("VmRSS:")
    );
    fs::write(root.join(phase), peak.to_string()).unwrap();
}

#[tokio::test]
async fn bounded_checkpoint_and_recovery_memory() {
    if let Ok(phase) = std::env::var(PHASE) {
        assert!(matches!(phase.as_str(), "checkpoint" | "clean" | "replay"));
        exercise(Path::new(&std::env::var_os(ROOT).unwrap()), &phase).await;
        return;
    }
    let root = tempfile::tempdir().unwrap();
    let mut measurements = Vec::new();
    for phase in ["checkpoint", "clean", "replay"] {
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["bounded_checkpoint_and_recovery_memory", "--nocapture"])
            .env(PHASE, phase)
            .env(ROOT, root.path())
            .output()
            .unwrap();
        eprint!("{}", String::from_utf8_lossy(&result.stderr));
        assert!(result.status.success(), "{phase} child failed");
        let peak = fs::read_to_string(root.path().join(phase))
            .unwrap()
            .parse::<u64>()
            .unwrap();
        measurements.push((phase, peak));
    }
    // Upstream peaks grew by 188/167/141 MiB. Budget four payloads for
    // rows, encoding/decoding buffers and allocator retention, plus noise.
    // This measures process RSS, not the number of live Rust objects.
    for (phase, peak) in measurements {
        assert!(
            peak < 4 * PAYLOAD_KIB + RSS_SLACK_KIB,
            "{phase} used {peak} KiB"
        );
    }
}
