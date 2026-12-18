//! Contracts for the read-only label bitmap audit.

use std::num::{NonZeroU32, NonZeroU64};
use std::sync::Arc;

use bytes::Bytes;
use slatedb::object_store::memory::InMemory;
use slatedb::{Db, IsolationLevel};

use super::*;
use crate::encoding::property::Property;
use crate::encoding::v2::keys::{DataKey, DataKeyKind};
use crate::encoding::v2::legacy::edge_property_pair::LegacyEdgePropertyPairKey;
use crate::index_lifecycle::label_source::testing;
use crate::migrations::LabelStage;

async fn test_db(name: &str) -> Db {
    Db::builder(name, Arc::new(InMemory::new()))
        .with_merge_operator(Arc::new(crate::merge_operator::HelixMergeOperator::new()))
        .build()
        .await
        .expect("audit test database opens")
}

fn labelled(label: &str) -> Vec<Property> {
    vec![
        Property::string("$label", label),
        Property::string("name", "x"),
    ]
}

async fn run(db: &Db, scope: DataScope) -> LabelBitmapAudit {
    run_scan(db, scope, LabelAuditScan::Full).await
}

async fn run_scan(db: &Db, scope: DataScope, scan: LabelAuditScan) -> LabelBitmapAudit {
    let snapshot = db.snapshot().expect("snapshot opens");
    audit(snapshot.as_ref(), scope, scan)
        .await
        .expect("audit reads")
}

fn sample(seed: u64, windows: u32, window_rows: u32, window_bytes: u64) -> LabelAuditSample {
    LabelAuditSample {
        seed,
        windows: NonZeroU32::new(windows).expect("windows"),
        window_rows: NonZeroU32::new(window_rows).expect("window rows"),
        window_bytes: NonZeroU64::new(window_bytes).expect("window bytes"),
    }
}

/// A sample whose windows hold every row of the small stores below.
fn everything(seed: u64) -> LabelAuditScan {
    LabelAuditScan::Sampled(sample(seed, 4, 1024, 1 << 30))
}

fn finding<'a>(
    audit: &'a LabelBitmapAudit,
    kind: IndexElementKind,
    label: &str,
) -> &'a LabelBitmapFinding {
    audit
        .findings
        .iter()
        .find(|finding| finding.kind == kind && finding.label == label)
        .expect("the label has a finding")
}

/// Writes `store`'s rows at `stage` of the label identity migration: the
/// rows before the stage, then those after it, so each stage's bitmaps hold
/// rows written in both its layouts.
async fn staged_store(
    name: &str,
    stage: LabelStage,
    before: &[(IndexElementKind, u64, &str)],
    after: &[(IndexElementKind, u64, &str)],
) -> Db {
    let db = test_db(&format!("{name}-{stage:?}")).await;
    LabelStage::rewind(&db).await;
    for &(kind, id, label) in before {
        testing::put_source_row(&db, DataScope::LegacyUnscoped, kind, id, &labelled(label)).await;
    }
    stage.reach(&db).await;
    for &(kind, id, label) in after {
        testing::put_source_row(&db, DataScope::LegacyUnscoped, kind, id, &labelled(label)).await;
    }
    db
}

/// A store whose rows are all in their bitmaps is complete at every stage
/// of the label identity migration.
#[tokio::test]
async fn a_store_whose_rows_are_all_in_their_bitmaps_is_complete() {
    let scope = DataScope::LegacyUnscoped;
    let (node, edge) = (IndexElementKind::Node, IndexElementKind::Edge);
    for stage in LabelStage::ALL {
        let db = staged_store(
            "label-audit-clean",
            stage,
            &[(node, 1, "User"), (node, 2, "User"), (edge, 4, "FOLLOWS")],
            &[(node, 3, "User"), (node, 4, "Post"), (edge, 5, "FOLLOWS")],
        )
        .await;
        // A retired `[from][to]` edge row is no entity and is not audited.
        db.put(
            DataKey::Data {
                scope,
                kind: DataKeyKind::EdgePropertyPair(LegacyEdgePropertyPairKey::new(1, 2)),
            }
            .to_bytes(),
            crate::encoding::v2::values::property::encode_properties(&labelled("FOLLOWS")),
        )
        .await
        .expect("legacy row writes");

        let audit = run(&db, scope).await;
        assert!(audit.is_complete(), "{stage:?}: {audit:?}");
        assert_eq!(audit.unreadable_rows, 0);
        assert_eq!(
            audit.rows_read, 7,
            "{stage:?}: six entities and the retired row"
        );
        assert_eq!(finding(&audit, node, "User").members, 3);
        // Windows that hold every row find what the full audit finds.
        let sampled = run_scan(&db, scope, everything(1)).await;
        assert_eq!(sampled.scan, everything(1));
        assert_eq!(sampled.findings, audit.findings, "{stage:?}");
        assert_eq!(
            audit
                .findings
                .iter()
                .map(|finding| (finding.kind, finding.label.as_str(), finding.rows))
                .collect::<Vec<_>>(),
            [
                (IndexElementKind::Node, "Post", 1),
                (IndexElementKind::Node, "User", 3),
                (IndexElementKind::Edge, "FOLLOWS", 2),
            ],
            "{stage:?}"
        );
        assert!(
            audit.findings.iter().all(|finding| finding.extra == 0),
            "{stage:?}: {audit:?}"
        );
    }
}

/// Rows missing from the bitmaps a stage reads, and members that are no row
/// of the label, are reported at every stage of the label identity
/// migration.
#[tokio::test]
async fn rows_missing_from_their_bitmap_and_stale_members_are_reported() {
    let scope = DataScope::LegacyUnscoped;
    let (node, edge) = (IndexElementKind::Node, IndexElementKind::Edge);
    for stage in LabelStage::ALL {
        let db = staged_store(
            "label-audit-gaps",
            stage,
            &[(node, 1, "User"), (node, 2, "User"), (edge, 7, "LIKES")],
            &[(node, 3, "User")],
        )
        .await;
        let transaction = db.begin(IsolationLevel::Snapshot).expect("write begins");
        testing::stage_departure(&transaction, scope, node, "User", 2).await;
        testing::stage_departure(&transaction, scope, edge, "LIKES", 7).await;
        // A member without a row, and one whose row carries another label.
        testing::stage_member(&transaction, scope, node, "User", 99).await;
        testing::stage_member(&transaction, scope, node, "User", 5).await;
        transaction.commit().await.expect("write commits");
        testing::put_source_row(&db, scope, node, 5, &labelled("Post")).await;
        testing::put_raw_source_row(
            &db,
            scope,
            node,
            6,
            "User",
            Bytes::from_static(b"not a property row"),
        )
        .await;

        let audit = run(&db, scope).await;
        assert!(!audit.is_complete(), "{stage:?}");
        assert_eq!(audit.unreadable_rows, 1);
        let user = finding(&audit, node, "User");
        assert_eq!(user.rows, 3);
        assert_eq!(user.missing.iter().collect::<Vec<_>>(), [2], "{stage:?}");
        assert_eq!(user.extra, 3, "{stage:?}: 99, 5 and the unreadable 6");
        assert_eq!(
            user.members, 5,
            "{stage:?}: 1, 3, 5, the unreadable 6 and 99"
        );
        let likes = finding(&audit, edge, "LIKES");
        assert_eq!(likes.missing.iter().collect::<Vec<_>>(), [7], "{stage:?}");
        assert_eq!(likes.members, 0);
        assert!(finding(&audit, node, "Post").missing.is_empty());
        // Windows that hold every row, from below the first to past the
        // last, count every stale member too.
        let sampled = run_scan(&db, scope, everything(2)).await;
        assert_eq!(sampled.findings, audit.findings, "{stage:?}");
        assert_eq!(sampled.unreadable_rows, 1);
    }
}

#[tokio::test]
async fn the_audit_reads_only_its_scope() {
    let db = test_db("label-audit-scopes").await;
    let tenant = DataScope::Tenant(crate::encoding::v2::keys::scope::TenantId::from_u128(7));
    testing::put_source_row(&db, tenant, IndexElementKind::Node, 1, &labelled("User")).await;
    let transaction = db.begin(IsolationLevel::Snapshot).expect("write begins");
    testing::stage_departure(&transaction, tenant, IndexElementKind::Node, "User", 1).await;
    transaction.commit().await.expect("write commits");
    testing::put_source_row(
        &db,
        DataScope::LegacyUnscoped,
        IndexElementKind::Node,
        1,
        &labelled("User"),
    )
    .await;

    for scan in [LabelAuditScan::Full, everything(3)] {
        assert!(run_scan(&db, DataScope::LegacyUnscoped, scan)
            .await
            .is_complete());
        let tenant_audit = run_scan(&db, tenant, scan).await;
        assert_eq!(
            finding(&tenant_audit, IndexElementKind::Node, "User")
                .missing
                .iter()
                .collect::<Vec<_>>(),
            [1],
            "{scan:?}"
        );
    }
}

/// Writes each `(kind, id, label)` as a source row of `scope` and adds it to
/// its label's bitmap, all in one commit.
async fn put_rows(db: &Db, scope: DataScope, rows: &[(IndexElementKind, u64, &str)]) {
    let transaction = db.begin(IsolationLevel::Snapshot).expect("write begins");
    for &(kind, id, label) in rows {
        testing::stage_member(&transaction, scope, kind, label, id).await;
        transaction
            .put(
                crate::index_lifecycle::label_source::source_key(scope, kind, id),
                crate::encoding::v2::values::property::encode_properties(&labelled(label)),
            )
            .expect("row stages");
    }
    transaction.commit().await.expect("write commits");
}

const SAMPLED_ROWS: u64 = 1000;
const WINDOW_ROWS: u32 = 20;

/// The id ranges [`Read::windows`] covers over nodes `1..=SAMPLED_ROWS`,
/// one entity per id: each window reads `WINDOW_ROWS` ids.
fn covered(sample: LabelAuditSample) -> Vec<std::ops::RangeInclusive<u64>> {
    sample
        .window_starts(1, SAMPLED_ROWS)
        .into_iter()
        .map(|start| {
            let end = start + u64::from(WINDOW_ROWS) - 1;
            let end = if end >= SAMPLED_ROWS { u64::MAX } else { end };
            (if start == 1 { 0 } else { start })..=end
        })
        .collect()
}

/// A sampled audit reads only its windows, bounded in rows and in bytes,
/// and still reports a row missing from its bitmap and a stale member
/// inside a window, at every stage of the label identity migration. A gap
/// outside every window goes unseen by one seed but not by every seed. The
/// exact label rows report every label's cardinality, read or not; hash
/// rows name no label, so a store reading them reports only labels read.
#[tokio::test]
async fn a_sampled_audit_reads_its_windows_and_reports_their_gaps() {
    let scope = DataScope::LegacyUnscoped;
    let node = IndexElementKind::Node;
    let seed = 7;
    let windows = covered(sample(seed, 4, WINDOW_ROWS, 1 << 20));
    let in_window = |id: u64| windows.iter().any(|window| window.contains(&id));
    assert!(
        windows.iter().all(|window| window.end() < &SAMPLED_ROWS)
            && windows
                .windows(2)
                .all(|pair| pair[0].end() < pair[1].start()),
        "seed {seed} keeps the windows apart and clear of the last row: {windows:?}"
    );
    // A gap mid-range, where any seed's window covers it with 8% odds.
    let rare = (1..=SAMPLED_ROWS).find(|&id| !in_window(id)).unwrap();
    let gap = (SAMPLED_ROWS / 2..=SAMPLED_ROWS)
        .find(|&id| !in_window(id))
        .unwrap();
    let (missing, stale) = (windows[1].start() + 5, windows[2].start() + 3);
    let rows: Vec<_> = (1..=SAMPLED_ROWS)
        .map(|id| (node, id, if id == rare { "Rare" } else { "User" }))
        .collect();

    for stage in LabelStage::ALL {
        let db = test_db(&format!("label-audit-sampled-{stage:?}")).await;
        LabelStage::rewind(&db).await;
        put_rows(&db, scope, &rows).await;
        stage.reach(&db).await;
        let transaction = db.begin(IsolationLevel::Snapshot).expect("write begins");
        testing::stage_departure(&transaction, scope, node, "User", missing).await;
        testing::stage_departure(&transaction, scope, node, "User", gap).await;
        testing::stage_member(&transaction, scope, node, "Rare", stale).await;
        transaction.commit().await.expect("write commits");

        let full = run(&db, scope).await;
        assert_eq!(
            finding(&full, node, "User")
                .missing
                .iter()
                .collect::<Vec<_>>(),
            [missing.min(gap), missing.max(gap)],
            "{stage:?}"
        );

        let audit = run_scan(
            &db,
            scope,
            LabelAuditScan::Sampled(sample(seed, 4, WINDOW_ROWS, 1 << 20)),
        )
        .await;
        assert_eq!(audit.rows_read, 4 * u64::from(WINDOW_ROWS), "{stage:?}");
        assert!(!audit.is_complete(), "{stage:?}");
        let user = finding(&audit, node, "User");
        assert_eq!(
            user.missing.iter().collect::<Vec<_>>(),
            [missing],
            "{stage:?}"
        );
        assert_eq!(user.rows, 4 * u64::from(WINDOW_ROWS), "{stage:?}");
        assert_eq!(
            user.members,
            SAMPLED_ROWS - 3,
            "{stage:?}: all but rare, missing, gap"
        );
        assert_eq!(user.extra, 0, "{stage:?}");
        let rare_finding = audit
            .findings
            .iter()
            .find(|finding| finding.label == "Rare");
        match stage {
            LabelStage::Published => {
                let rare_finding = rare_finding.expect("an exact label row names Rare");
                assert_eq!(
                    (rare_finding.rows, rare_finding.members, rare_finding.extra),
                    (0, 2, 1),
                    "Rare's row lies outside every window; the stale member inside one"
                );
            }
            LabelStage::BeforeCopy | LabelStage::Copying => {
                assert!(rare_finding.is_none(), "{stage:?}: hash rows name no label");
            }
        }

        // A one-byte window reads one row.
        let narrow = run_scan(
            &db,
            scope,
            LabelAuditScan::Sampled(sample(seed, 4, WINDOW_ROWS, 1)),
        )
        .await;
        assert_eq!(narrow.rows_read, 4, "{stage:?}");

        // Other seeds read other slices: some find the gap, not all.
        let mut found_gap = 0;
        for seed in 0..64 {
            let other = run_scan(
                &db,
                scope,
                LabelAuditScan::Sampled(sample(seed, 4, WINDOW_ROWS, 1 << 20)),
            )
            .await;
            if finding(&other, node, "User").missing.contains(gap) {
                found_gap += 1;
            }
        }
        assert!(
            (1..64).contains(&found_gap),
            "{stage:?}: {found_gap} of 64 seeds"
        );
    }
}

/// An empty store or kind has no window, and a store whose rows are fewer
/// than its windows is read whole.
#[tokio::test]
async fn sampled_audits_of_tiny_stores_read_them_whole() {
    let scope = DataScope::LegacyUnscoped;
    let db = test_db("label-audit-tiny").await;
    let empty = run_scan(&db, scope, everything(4)).await;
    assert_eq!((empty.rows_read, empty.findings.len()), (0, 0));

    put_rows(&db, scope, &[(IndexElementKind::Edge, 9, "KNOWS")]).await;
    let one = run_scan(&db, scope, LabelAuditScan::Sampled(sample(5, 8, 1, 1))).await;
    assert_eq!(one.rows_read, 1);
    assert_eq!(one.findings, run(&db, scope).await.findings);
}

/// Successive seeds start every window in its own slice, at different
/// offsets, so a run of them covers the id range.
#[test]
fn window_starts_rotate_through_each_slice_with_the_seed() {
    let runs: Vec<_> = (0..64)
        .map(|seed| sample(seed, 4, WINDOW_ROWS, 1).window_starts(1, SAMPLED_ROWS))
        .collect();
    for starts in &runs {
        assert_eq!(starts.len(), 4);
        for (slice, &start) in starts.iter().enumerate() {
            assert_eq!((start - 1) / 250, slice as u64, "{starts:?}");
        }
    }
    let distinct: std::collections::BTreeSet<_> = runs.iter().collect();
    assert_eq!(distinct.len(), runs.len(), "every seed starts elsewhere");
    let read: std::collections::BTreeSet<u64> = runs
        .iter()
        .flatten()
        .flat_map(|&start| start..start + u64::from(WINDOW_ROWS))
        .filter(|&id| id <= SAMPLED_ROWS)
        .collect();
    assert!(
        read.len() as u64 * 100 >= SAMPLED_ROWS * 97,
        "64 runs reading 8% each cover {} of {SAMPLED_ROWS} ids",
        read.len()
    );
    // The whole u64 range and a single id work without overflow.
    assert_eq!(
        sample(1, 4, 1, 1).window_starts(u64::MAX, u64::MAX),
        [u64::MAX]
    );
    assert_eq!(sample(1, 4, 1, 1).window_starts(0, u64::MAX).len(), 4);
}

#[test]
#[should_panic(expected = "is empty")]
fn window_starts_refuse_an_empty_range() {
    let _ = sample(1, 1, 1, 1).window_starts(2, 1);
}
