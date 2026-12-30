#![allow(clippy::unwrap_used)]

use super::*;
use elephant_types::records::{BaseFields, Event};
use elephant_types::Link;

fn event() -> (CanonicalRecord, RecordId, PublicationFence) {
    let publication = PublicationFence {
        source_id: RecordId::new_v4(TableName::Source),
        generation: "generation".into(),
        revision_id: "revision".into(),
        operation_id: "acceptance".into(),
    };
    let mut base = BaseFields::new(
        RecordId::new_v4(TableName::Event),
        "space".into(),
        "author".into(),
    );
    base.provenance.sources.push(publication.source_id.clone());
    let target = RecordId::new_v4(TableName::Entity);
    base.subjects.push(Link::new(target.clone()));
    let event = Event::new(
        base,
        "archived",
        vec![],
        vec![Link::new(publication.source_id.clone())],
    )
    .unwrap();
    (CanonicalRecord::Event(Box::new(event)), target, publication)
}

#[test]
fn only_the_original_live_to_deleted_image_and_typed_target_match() {
    let (live, target, _) = event();
    let mut retired = live.clone();
    retired.base_mut().soft_delete();
    let check =
        |original: &CanonicalRecord,
         after: &CanonicalRecord,
         now: &CanonicalRecord,
         reached: &CanonicalRecord,
         link: &RecordId| { compare_images(original.clone(), after, now, reached, link) };
    check(&live, &retired, &retired, &retired, &target).unwrap();
    assert!(check(&live, &live, &live, &live, &target).is_err());
    assert!(check(&retired, &retired, &retired, &retired, &target).is_err());
    assert!(check(
        &live,
        &retired,
        &retired,
        &retired,
        &RecordId::new_v4(TableName::Entity)
    )
    .is_err());
    let mut changed = retired.clone();
    changed.base_mut().updated_at += chrono::Duration::seconds(1);
    assert_eq!(
        changed.fingerprint().unwrap(),
        retired.fingerprint().unwrap()
    );
    assert!(check(&live, &retired, &changed, &retired, &target).is_err());
    assert!(check(&live, &retired, &retired, &changed, &target).is_err());
    changed.base_mut().security.level += 1;
    assert!(check(&live, &changed, &changed, &changed, &target).is_err());
    let mut altered = retired.clone();
    if let CanonicalRecord::Event(row) = &mut altered {
        row.title.push_str(" changed");
    }
    assert!(check(&live, &altered, &altered, &altered, &target).is_err());
}

#[test]
fn require_single_native_owner_exact_content_and_commit_pointer() {
    let (live, _, publication) = event();
    let mut support = SourceEffectSupport {
        space_id: "space".into(),
        source_id: publication.source_id.clone(),
        source_revision: publication.revision_id.clone(),
        record_id: live.base().id.clone(),
        historical_unknown: None,
        historical_origin: None,
        independent: false,
        record_fingerprint: live.fingerprint().unwrap(),
        last_commit_id: Some("commit".into()),
    };
    let check = |s: &SourceEffectSupport| {
        exclusive_commit(&live, &publication, std::slice::from_ref(s)).is_ok()
    };
    assert!(check(&support));
    assert!(exclusive_commit(&live, &publication, &[]).is_err());
    assert!(exclusive_commit(&live, &publication, &[support.clone(), support.clone()]).is_err());
    let mut mixed = live.clone();
    mixed
        .base_mut()
        .provenance
        .sources
        .push(RecordId::new_v4(TableName::Source));
    let mut other = support.clone();
    other.record_fingerprint = mixed.fingerprint().unwrap();
    assert!(exclusive_commit(&mixed, &publication, &[other]).is_err());
    support.independent = true;
    assert!(!check(&support));
    support.independent = false;
    support.last_commit_id = None;
    assert!(!check(&support));
    support.last_commit_id = Some("commit".into());
    support.record_fingerprint.clear();
    assert!(!check(&support));
}

#[test]
fn earlier_acceptance_of_same_revision_and_unrelated_receipt_fail() {
    let (live, _, publication) = event();
    let id = &live.base().id;
    let mut receipt = CanonicalCommitReceipt {
        historical_import: None,
        space_id: "space".into(),
        commit_id: "commit".into(),
        input_fingerprint: "input".into(),
        plan_fingerprint: "plan".into(),
        replay_output: None,
        source_ids: vec![publication.source_id.clone()],
        publication_authority: Some(publication.clone()),
        maintenance_authority: vec![],
        source_id: Some(publication.source_id.clone()),
        source_revision: Some(publication.revision_id.clone()),
        effect_ids: vec![id.clone()],
        extension_ids: vec![],
        outbox_ids: vec![],
        committed_at: chrono::Utc::now(),
    };
    let check = |r: &CanonicalCommitReceipt| check_commit(r, "space", "commit", &publication, id);
    check(&receipt).unwrap();
    let mut earlier = publication.clone();
    earlier.operation_id = "earlier".into();
    earlier.generation = "previous".into();
    receipt.publication_authority = Some(earlier);
    assert!(check(&receipt).is_err());
    receipt.publication_authority = Some(publication.clone());
    receipt.effect_ids.push(id.clone());
    assert!(check(&receipt).is_err());
    receipt.effect_ids.clear();
    assert!(check(&receipt).is_err());
}
