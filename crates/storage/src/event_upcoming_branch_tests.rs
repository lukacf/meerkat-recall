//! The upcoming-window query split into one index range per inclusion rule:
//! the same rows in the same order as the single OR query it replaces (every
//! window, page size and status mix), each branch on its index, and the
//! optional status exclusion equal to filtering the unexcluded answer.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::significant_drop_tightening
)]
use super::*;
use crate::{Repository, StorageConfig};
use elephant_types::records::event::TimePrecision;
use elephant_types::records::BaseFields;
use elephant_types::{Link, RecordId, TableName};
use std::sync::atomic::{AtomicU64, Ordering};

static DB: AtomicU64 = AtomicU64::new(0);

async fn migrated() -> StorageClient {
    let client = StorageClient::new(StorageConfig {
        database: format!(
            "event_upcoming_branches_{}",
            DB.fetch_add(1, Ordering::SeqCst)
        ),
        ..StorageConfig::default()
    })
    .await
    .unwrap();
    for sql in [
        include_str!("../../migrations/sql/001_init.surql"),
        include_str!("../../migrations/sql/002_indexes.surql"),
        include_str!("../../migrations/sql/003_flexible_nested_objects.surql"),
        include_str!("../../migrations/sql/004_space_config.surql"),
        include_str!("../../migrations/sql/005_entity_embedding.surql"),
        include_str!("../../migrations/sql/006_add_space_purpose.surql"),
        include_str!("../../migrations/sql/007_drop_doc_chunk.surql"),
        include_str!("../../migrations/sql/008_add_space_skill.surql"),
        include_str!("../../migrations/sql/009_freeform_entity_type.surql"),
        include_str!("../../migrations/sql/010_add_event.surql"),
    ] {
        client.query(sql).await.unwrap();
    }
    client
}

fn now() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-10-11T10:00:00Z")
        .unwrap()
        .with_timezone(&Utc)
}

/// A deterministic population around `now()`: many statuses, precisions,
/// in-progress and ended rows, rows without a start, deleted rows, another
/// space, and repeated start instants (ties).
async fn populate(repo: &EventRepository) -> Vec<RecordId> {
    let statuses = [
        EventStatus::Approved,
        EventStatus::Candidate,
        EventStatus::Superseded,
        EventStatus::Rejected,
    ];
    let precisions = [
        TimePrecision::Day,
        TimePrecision::Minute,
        TimePrecision::Exact,
    ];
    let mut deleted = Vec::new();
    let mut state: u64 = 0x5eed;
    let mut next = |bound: u64| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (state >> 33) % bound
    };
    for n in 0..360_u64 {
        let space = if n % 7 == 0 { "other" } else { "s" };
        let mut event = Event::new(
            BaseFields::new(
                RecordId::new_v4(TableName::Event),
                space.into(),
                "test".into(),
            ),
            format!("event {n}"),
            vec![Link::new(RecordId::new_v4(TableName::Assertion))],
            Vec::new(),
        )
        .unwrap();
        event.status = statuses[usize::try_from(next(4)).unwrap()];
        event.time_precision = precisions[usize::try_from(next(3)).unwrap()];
        // Hours relative to now in [-60 days, +40 days]; every 9th row repeats
        // one of a few instants to make ties.
        let hours = if n % 9 == 0 {
            [-30_i64, -2, 0, 5, 48][usize::try_from(next(5)).unwrap()]
        } else {
            i64::try_from(next(2400)).unwrap() - 1440
        };
        event.time_start = (n % 23 != 0).then(|| now() + Duration::hours(hours));
        event.time_end = match next(4) {
            0 => None,
            1 => event.time_start.map(|start| start + Duration::hours(1)),
            2 => event.time_start.map(|start| start + Duration::days(30)),
            _ => {
                let end = now() + Duration::hours(i64::try_from(next(200)).unwrap() - 100);
                Some(event.time_start.map_or(end, |start| start.max(end)))
            }
        };
        let event = repo.create(event).await.unwrap();
        if n % 11 == 0 {
            repo.delete(space, &event.base.id).await.unwrap();
            deleted.push(event.base.id);
        }
    }
    deleted
}

/// The single query this change replaces, verbatim (cf60185).
async fn single_or_query(
    client: &StorageClient,
    space_id: &str,
    days: u32,
    now: DateTime<Utc>,
    max_rows: usize,
) -> Vec<(String, Option<DateTime<Utc>>)> {
    let horizon = now + Duration::days(i64::from(days));
    let day_floor = now - Duration::hours(UPCOMING_DAY_PRECISION_GRACE_HOURS);
    let mut response = client
        .query_bind(
            &format!(
                "SELECT {EVENT_PROJECTION} FROM event \
                 WHERE space_id = $space_id AND deleted_at IS NONE \
                 AND time_start IS NOT NONE AND time_start <= $horizon \
                 AND (time_start >= $now \
                      OR (time_end IS NOT NONE AND time_end >= $now) \
                      OR (time_precision = 'day' AND time_start >= $day_floor)) \
                 ORDER BY time_start ASC LIMIT $max_rows"
            ),
            crate::bindings! {
                "space_id" => space_id,
                "now" => now,
                "horizon" => horizon,
                "day_floor" => day_floor,
                "max_rows" => i64::try_from(max_rows).unwrap_or(i64::MAX),
            },
        )
        .await
        .unwrap();
    let rows: Vec<EventDb> = response.take(0).unwrap();
    rows.into_iter()
        .map(|row| {
            let event = Event::try_from(row).unwrap();
            (event.base.id.to_string(), event.time_start)
        })
        .collect()
}

fn ids(events: &[Event]) -> Vec<String> {
    events
        .iter()
        .map(|event| event.base.id.to_string())
        .collect()
}

#[tokio::test]
async fn branches_return_the_single_query_rows_in_order() {
    let client = migrated().await;
    let repo = EventRepository::new(client.clone());
    populate(&repo).await;
    let mut checked = 0;
    let mut tie_reorders = 0;
    for hours in [-48_i64, -1, 0, 7, 100] {
        let at = now() + Duration::hours(hours);
        for days in [1_u32, 7, 14, 30, 365] {
            for max_rows in [1_usize, 5, 50, 1000] {
                for space in ["s", "other"] {
                    let expected = single_or_query(&client, space, days, at, max_rows).await;
                    let again = single_or_query(&client, space, days, at, max_rows).await;
                    let actual = repo
                        .get_upcoming_at(space, days, at, max_rows)
                        .await
                        .unwrap();
                    let case = format!("{space} {hours}h {days}d {max_rows}");
                    // The replaced query orders by time_start only; among equal
                    // starts its order is whatever its ordered-limit collector
                    // yields. The branches order ties by id, as the embedded
                    // backend always has. Same rows, same starts, position by
                    // position; only the order inside a tie may differ.
                    let starts = |rows: &[(String, Option<DateTime<Utc>>)]| {
                        rows.iter().map(|(_, start)| *start).collect::<Vec<_>>()
                    };
                    assert_eq!(starts(&actual_rows(&actual)), starts(&expected), "{case}");
                    let actual = actual_rows(&actual);
                    // Ties are ordered by id, deterministically.
                    let keys: Vec<_> = actual
                        .iter()
                        .map(|(id, start)| (*start, id.clone()))
                        .collect();
                    let mut sorted = keys.clone();
                    sorted.sort();
                    assert_eq!(keys, sorted, "{case}: ordered by (time_start, id)");
                    if actual != expected {
                        tie_reorders += 1;
                    }
                    // Rows before the last start are the same rows. At the
                    // last start a cut may fall inside a tie; then both keep
                    // some members of that tie, all of them real matches.
                    let last = expected.last().map(|(_, start)| *start);
                    let before = |rows: &[(String, Option<DateTime<Utc>>)]| {
                        let mut ids: Vec<_> = rows
                            .iter()
                            .filter(|(_, start)| Some(*start) != last)
                            .map(|(id, _)| id.clone())
                            .collect();
                        ids.sort();
                        ids
                    };
                    assert_eq!(before(&actual), before(&expected), "{case}");
                    let unlimited = single_or_query(&client, space, days, at, 100_000).await;
                    for (id, start) in actual.iter().filter(|(_, start)| Some(*start) == last) {
                        assert!(unlimited.contains(&(id.clone(), *start)), "{case}: {id}");
                    }
                    if max_rows >= 1000 {
                        // Unlimited: the replaced query's tie order is also stable run to run.
                        assert_eq!(expected, again, "{case}");
                    }
                    checked += expected.len();
                }
            }
        }
    }
    assert!(checked > 1000, "the comparison is not vacuous: {checked}");
    eprintln!("tie reorders: {tie_reorders}");
}

fn actual_rows(events: &[Event]) -> Vec<(String, Option<DateTime<Utc>>)> {
    events
        .iter()
        .map(|event| (event.base.id.to_string(), event.time_start))
        .collect()
}

#[tokio::test]
async fn excluded_statuses_equal_filtering_the_unexcluded_answer() {
    let dead = [EventStatus::Superseded, EventStatus::Rejected];
    for embedded in [false, true] {
        let client = if embedded {
            StorageClient::new_embedded().await.unwrap()
        } else {
            migrated().await
        };
        let repo = EventRepository::new(client);
        populate(&repo).await;
        for hours in [-1_i64, 0, 7] {
            let at = now() + Duration::hours(hours);
            for days in [7_u32, 30] {
                let all = repo.get_upcoming_at("s", days, at, 100_000).await.unwrap();
                assert!(
                    all.iter().any(|event| dead.contains(&event.status)),
                    "{embedded}"
                );
                for max_rows in [1_usize, 5, 50, 1000] {
                    let mut expected: Vec<_> = all
                        .iter()
                        .filter(|event| !dead.contains(&event.status))
                        .cloned()
                        .collect();
                    expected.truncate(max_rows);
                    let actual = repo
                        .get_upcoming_excluding_at("s", days, at, max_rows, &dead)
                        .await
                        .unwrap();
                    assert_eq!(
                        ids(&actual),
                        ids(&expected),
                        "{embedded} {hours}h {days}d {max_rows}"
                    );
                }
            }
        }
    }
}

async fn plan(client: &StorageClient, sql: &str) -> String {
    let at = now();
    let mut response = client
        .query_bind(
            &format!("{} EXPLAIN FULL;", sql.trim_end_matches(';')),
            crate::bindings! {
                "space_id" => "s",
                "now" => at,
                "horizon" => at + Duration::days(14),
                "day_floor" => at - Duration::hours(24),
                "excluded" => Vec::<String>::new(),
                "max_rows" => 1000_i64,
            },
        )
        .await
        .unwrap();
    let plan: Vec<serde_json::Value> = response.take(0).unwrap();
    serde_json::to_string(&plan).unwrap()
}

#[tokio::test]
async fn each_branch_reads_one_index_range_where_the_single_query_iterated_the_table() {
    let client = migrated().await;
    let repo = EventRepository::new(client.clone());
    populate(&repo).await;
    let horizon = "time_start <= $horizon";
    let single = format!(
        "SELECT {EVENT_PROJECTION} FROM event WHERE space_id = $space_id AND deleted_at IS NONE \
         AND time_start IS NOT NONE AND {horizon} AND (time_start >= $now \
         OR (time_end IS NOT NONE AND time_end >= $now) \
         OR (time_precision = 'day' AND time_start >= $day_floor)) \
         ORDER BY time_start ASC LIMIT $max_rows"
    );
    let single = plan(&client, &single).await;
    assert!(
        single.contains("Iterate Table"),
        "the replaced query: {single}"
    );
    let statements = upcoming_branch_statements();
    assert_eq!(statements.len(), UPCOMING_BRANCHES.len());
    for ((index, _), statement) in UPCOMING_BRANCHES.iter().zip(statements) {
        let branch = plan(&client, &statement).await;
        assert!(
            branch.contains("Iterate Index")
                && branch.contains(index)
                && !branch.contains("Iterate Table"),
            "{index}: {branch}"
        );
    }
}

/// Keyset paging: following `UpcomingAfter` from page to page returns exactly
/// the unpaged answer, in order, with no row twice or missing, including cuts
/// inside ties and with excluded statuses, on both stores.
#[tokio::test]
async fn resumed_pages_concatenate_to_the_whole_window() {
    let dead = [EventStatus::Superseded, EventStatus::Rejected];
    for embedded in [false, true] {
        let client = if embedded {
            StorageClient::new_embedded().await.unwrap()
        } else {
            migrated().await
        };
        let repo = EventRepository::new(client);
        populate(&repo).await;
        let mut checked = 0;
        for hours in [-1_i64, 0, 7] {
            let at = now() + Duration::hours(hours);
            for days in [7_u32, 30] {
                for excluded in [&[][..], &dead[..]] {
                    let whole = repo
                        .get_upcoming_excluding_at("s", days, at, 100_000, excluded)
                        .await
                        .unwrap();
                    for max_rows in [10_usize, 25, 1000] {
                        let case = format!("{embedded} {hours}h {days}d {max_rows} {excluded:?}");
                        let mut paged = Vec::new();
                        let mut after = None;
                        for _ in 0..200 {
                            let page = repo
                                .get_upcoming_page_at(
                                    "s",
                                    days,
                                    at,
                                    max_rows,
                                    excluded,
                                    after.as_ref(),
                                )
                                .await
                                .unwrap();
                            assert!(page.events.len() <= max_rows, "{case}");
                            if let Some(last) = page.events.last() {
                                after = UpcomingAfter::of(last);
                            }
                            paged.extend(page.events);
                            if !page.scan_exhausted {
                                break;
                            }
                        }
                        assert_eq!(ids(&paged), ids(&whole), "{case}");
                        checked += paged.len();
                    }
                }
            }
        }
        assert!(
            checked > 1000,
            "{embedded}: the comparison is not vacuous: {checked}"
        );
    }
}

#[tokio::test]
async fn a_resumed_branch_still_reads_one_index_range() {
    let client = migrated().await;
    let repo = EventRepository::new(client.clone());
    populate(&repo).await;
    let statements = upcoming_branch_statements_from(true);
    assert_eq!(statements.len(), 2 * UPCOMING_BRANCHES.len());
    for ((index, _), statement) in UPCOMING_BRANCHES
        .iter()
        .flat_map(|branch| [branch, branch])
        .zip(statements)
    {
        let at = now();
        let mut response = client
            .query_bind(
                &format!("{} EXPLAIN FULL;", statement.trim_end_matches(';')),
                crate::bindings! {
                    "space_id" => "s",
                    "now" => at,
                    "horizon" => at + Duration::days(14),
                    "day_floor" => at - Duration::hours(24),
                    "after_start" => at + Duration::hours(5),
                    "after_id" => crate::surreal::thing_from_record_id(&RecordId::new_v4(TableName::Event)),
                    "excluded" => Vec::<String>::new(),
                    "max_rows" => 1000_i64,
                },
            )
            .await
            .unwrap();
        let plan: Vec<serde_json::Value> = response.take(0).unwrap();
        let branch = serde_json::to_string(&plan).unwrap();
        assert!(
            branch.contains("Iterate Index")
                && branch.contains(index)
                && !branch.contains("Iterate Table"),
            "{index}: {branch}"
        );
    }
}

/// SWAP2_NATIVE_UPCOMING_CURSOR_TIE1: more events than one read's row bound
/// share one start instant. Paging the way list_upcoming_events does (a scan
/// of `UPCOMING_SCAN_LIMIT`, a page of 50, resume after the page's last row)
/// still reaches every one of them and the rows after the tie, on both stores.
#[tokio::test]
async fn a_tie_longer_than_the_scan_bound_pages_through() {
    let tie = UPCOMING_SCAN_LIMIT + 5;
    for embedded in [false, true] {
        let client = if embedded {
            StorageClient::new_embedded().await.unwrap()
        } else {
            migrated().await
        };
        let repo = EventRepository::new(client);
        let instant = now() + Duration::hours(3);
        let make = |title: String, start: DateTime<Utc>| {
            let mut event = Event::new(
                BaseFields::new(
                    RecordId::new_v4(TableName::Event),
                    "tie".into(),
                    "test".into(),
                ),
                title,
                vec![Link::new(RecordId::new_v4(TableName::Assertion))],
                Vec::new(),
            )
            .unwrap();
            event.status = EventStatus::Approved;
            event.time_precision = TimePrecision::Minute;
            event.time_start = Some(start);
            event
        };
        repo.create(make("before".into(), instant - Duration::minutes(1)))
            .await
            .unwrap();
        for n in 0..tie {
            repo.create(make(format!("tie {n}"), instant))
                .await
                .unwrap();
        }
        for n in 0..3 {
            repo.create(make(
                format!("after {n}"),
                instant + Duration::minutes(n + 1),
            ))
            .await
            .unwrap();
        }
        let whole = repo
            .get_upcoming_excluding_at("tie", 7, now(), 100_000, &[])
            .await
            .unwrap();
        assert_eq!(whole.len(), tie + 4, "{embedded}");

        let mut listed: Vec<Event> = Vec::new();
        let mut after: Option<UpcomingAfter> = None;
        for _ in 0..200 {
            let page = repo
                .get_upcoming_page_at("tie", 7, now(), UPCOMING_SCAN_LIMIT, &[], after.as_ref())
                .await
                .unwrap();
            let more = page.scan_exhausted || page.events.len() > 50;
            let shown: Vec<Event> = page.events.into_iter().take(50).collect();
            if more {
                assert!(
                    !shown.is_empty(),
                    "{embedded}: a truncated page made no progress"
                );
            }
            after = shown.last().and_then(UpcomingAfter::of);
            listed.extend(shown);
            if !more {
                break;
            }
        }
        assert_eq!(ids(&listed), ids(&whole), "{embedded}");
    }
}
