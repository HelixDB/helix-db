//! Fixtures that move a test store into and out of the dropped-generation
//! version, and drain its entries.
//!
//! Each fixture is compiled in its own configuration, so this module imports
//! its parent whole rather than a list that one of them would leave unused.

use super::*;

/// Moves a bootstrapped fixture store to
/// [`IndexStorageVersion::DROPPED_GENERATIONS`], as an open does.
#[cfg(test)]
pub(crate) async fn admit_fixture(db: &Db) {
    db.put(
        ManagedIndexKey::Global {
            kind: GlobalKey::StorageVersion,
        }
        .to_bytes(),
        encode_metadata_value(&IndexV2MetadataValue::StorageVersion(
            IndexStorageVersion::LABEL_IDENTITY,
        )),
    )
    .await
    .expect("fixture storage version is written");
    admit(db)
        .await
        .expect("fixture store admits dropped-generation entries");
    assert!(admitted(db).await.expect("storage version reads"));
}

/// Puts a fixture store that holds no dropped-generation entry back at
/// [`IndexStorageVersion::LABEL_IDENTITY`], as a store that has only been
/// served by writers that do not move it: its drops and aborts delete their
/// rows one by one. An open with leave to migrate admits it again.
///
/// # Errors
///
/// An entry is stored, which an image at that version could not read; or a
/// failed read or write.
#[cfg(feature = "index-lifecycle-testing")]
pub(crate) async fn unadmit_fixture(db: &Db) -> Result<()> {
    if !load_entries(db).await?.is_empty() {
        return Err(HelixDbError::InvariantViolation(
            "a store that holds a dropped-generation entry cannot refuse them".to_string(),
        ));
    }
    db.put(
        ManagedIndexKey::Global {
            kind: GlobalKey::StorageVersion,
        }
        .to_bytes(),
        encode_metadata_value(&IndexV2MetadataValue::StorageVersion(
            IndexStorageVersion::LABEL_IDENTITY,
        )),
    )
    .await
    .map_err(HelixDbError::from_storage_commit)?;
    Ok(())
}

/// Compacts on request until `db` holds no dropped-generation entry, for
/// tests that count the rows drops leave behind.
///
/// SlateDB publishes its oldest open reader only when it flushes a memtable
/// that holds rows, so a pass that finds the rows retained is followed by
/// the write of one node no index covers. The writer stops reading the
/// discarded rows at its next manifest poll, which may be after this returns.
pub(crate) async fn reclaim_fixture(db: &crate::HelixDB) {
    use helix_ast::value::PropertyInput;
    use helix_ast::{batch::write_batch, query::QueryRequest, traversal::g};

    use super::reclaim::DroppedStorageReclaim;

    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        loop {
            match db
                .reclaim_dropped_index_storage(std::time::Duration::from_secs(30))
                .await
                .expect("the reclaim runs")
            {
                DroppedStorageReclaim::Idle => break,
                // Rewritten, or lost to a compaction the scheduler picked:
                // the next call tells whether an entry is left. A caller is
                // never declined.
                DroppedStorageReclaim::Compacted { .. }
                | DroppedStorageReclaim::Declined { .. }
                | DroppedStorageReclaim::Incomplete { .. } => {}
                DroppedStorageReclaim::Retained { .. } => {
                    Box::pin(db.query(QueryRequest::write(write_batch().var_as(
                        "flushed",
                        g().add_n("DroppedReclaimFixture", Vec::<(&str, PropertyInput)>::new()),
                    ))))
                    .await
                    .expect("the fixture node is written");
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("every dropped generation is retired in time");
}
