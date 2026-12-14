//! Test-only fixtures that rewind a store's label rows and step it through the
//! label identity migration.

use super::*;

/// Files every exact label row of every scope back under its hash key, rewinds
/// the marker to [`IndexStorageVersion::OPERATION_QUEUES`], and forgets every
/// copy and cleanup: the store a binary before label identity left. The caller
/// must quiesce every write.
pub(crate) async fn make_legacy_label_fixture(db: &Db) -> Result<()> {
    use crate::encoding::v2::keys::{GlobalKey, ManagedIndexKey};
    use crate::encoding::v2::values::encode_metadata_value;
    use crate::encoding::v2::values::indexes::SecondaryEqualityBitmapValue;
    use crate::index_lifecycle::IndexV2MetadataValue;

    let mut walk = exact_rows(db, None).await?;
    let batch = Batch::begin(db).await?;
    while let Some((scope, _, row)) = walk.next().await? {
        let DataKey::Data {
            kind: DataKeyKind::PropertyIndex(key),
            ..
        } = DataKey::parse_from_slice(scope, &row.key)?
        else {
            unreachable!("label prefixes hold property index rows");
        };
        let legacy = match key {
            PropertyIndexKey::NodeLabel(key) => DataKey::Data {
                scope,
                kind: DataKeyKind::PropertyIndex(PropertyIndexKey::Equality(
                    label_hash::LegacyNodeLabelKey::for_label(key.identity().label()),
                )),
            }
            .to_bytes(),
            PropertyIndexKey::EdgeLabel(key) => DataKey::data_prefix(
                scope,
                label_hash::LegacyEdgeLabelKey::for_label(key.identity().label()).to_bytes(),
            ),
            PropertyIndexKey::EdgeLabelNeighbor(key) => DataKey::data_prefix(
                scope,
                label_hash::LegacyEdgeLabelNeighborKey::for_label(
                    key.direction(),
                    key.node_id(),
                    key.identity().label(),
                )
                .to_bytes(),
            ),
            other @ (PropertyIndexKey::Equality(_)
            | PropertyIndexKey::EdgeEquality(_)
            | PropertyIndexKey::GlobalEdgeEquality(_)
            | PropertyIndexKey::Range(_)
            | PropertyIndexKey::EdgeRange(_)
            | PropertyIndexKey::GlobalEdgeRange(_)) => {
                unreachable!("label prefixes hold only label rows, got {other:?}")
            }
        };
        batch.transaction.merge(
            legacy,
            SecondaryEqualityBitmapValue::new(
                SecondaryEqualityValue::decode(&row.value)?.into_ids(),
            )
            .encode(),
        )?;
        batch.transaction.delete(&row.key)?;
    }
    batch.commit(false).await?;
    let rewind = Batch::begin(db).await?;
    Mutation::put(
        &rewind.transaction,
        ManagedIndexKey::Global {
            kind: GlobalKey::StorageVersion,
        }
        .to_bytes(),
        encode_metadata_value(&IndexV2MetadataValue::StorageVersion(
            IndexStorageVersion::OPERATION_QUEUES,
        )),
    )?;
    for name in [
        LABEL_IDENTITY_COPY_PROGRESS,
        LABEL_HASH_CLEANUP_READY,
        LABEL_HASH_CLEANUP_PROGRESS,
    ] {
        rewind
            .transaction
            .delete(crate::migrations::scoped_metadata_key(
                DataScope::LegacyUnscoped,
                name,
            ))?;
    }
    rewind.commit(false).await?;
    db.flush().await?;
    Ok(())
}

/// How far a test store's label identity migration has gone, for tests of
/// what reads label rows at each stage a writer may serve.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LabelStage {
    /// Version 5, before the copy: label rows are hash-keyed only.
    BeforeCopy,
    /// Version 6, one member copied: reads use the hash rows, every graph
    /// write files both keys, and the exact rows lack what was written
    /// before the copy began, but for that one member.
    Copying,
    /// Version 7: copied, published, and the hash rows cleaned up.
    Published,
}

impl LabelStage {
    pub(crate) const ALL: [Self; 3] = [Self::BeforeCopy, Self::Copying, Self::Published];

    /// Rewinds `db` to version 5 with every label row under its hash key
    /// ([`make_legacy_label_fixture`]), so rows written next are filed as a
    /// binary before label identity files them. The caller must quiesce
    /// every write.
    pub(crate) async fn rewind(db: &Db) {
        make_legacy_label_fixture(db)
            .await
            .expect("the store rewinds before label identity");
    }

    /// Moves `db`, rewound by [`Self::rewind`] and holding hash rows, to
    /// this stage through the migration's own steps.
    pub(crate) async fn reach(self, db: &Db) {
        let version = match self {
            Self::BeforeCopy => IndexStorageVersion::OPERATION_QUEUES,
            Self::Copying => {
                let writer = crate::HelixWriter::new(
                    std::sync::Arc::new(db.clone()),
                    4,
                    2,
                    std::sync::Arc::default(),
                );
                start_label_identity_copy(db)
                    .await
                    .expect("the copy starts");
                // One member a step: a row of two members is copied in part.
                let step =
                    copy_hash_label_rows_once(&writer, &mut LabelCopySession::with_limits(1, 1))
                        .await
                        .expect("one copy step runs");
                assert_eq!(
                    step,
                    LabelCopyStep::Copied,
                    "the store has hash rows to copy"
                );
                IndexStorageVersion::LABEL_COPY
            }
            Self::Published => {
                Self::publish(db).await;
                IndexStorageVersion::LABEL_IDENTITY
            }
        };
        assert_eq!(storage_version(db).await.unwrap(), version);
    }

    /// Takes `db`, rewound by [`Self::rewind`] or moved to any stage since,
    /// to [`Self::Published`]: starts the copy unless it runs, copies what
    /// is left, publishes, and deletes every hash row.
    pub(crate) async fn publish(db: &Db) {
        let writer = crate::HelixWriter::new(
            std::sync::Arc::new(db.clone()),
            4,
            2,
            std::sync::Arc::default(),
        );
        start_label_identity_copy(db)
            .await
            .expect("the copy starts");
        let mut session = LabelCopySession::new();
        while copy_hash_label_rows_once(&writer, &mut session)
            .await
            .expect("a copy step runs")
            .advanced()
        {}
        while delete_hash_label_rows_once(db, &mut session)
            .await
            .expect("a cleanup step runs")
            .advanced()
        {}
        assert!(
            hash_rows(db, None, None)
                .await
                .unwrap()
                .next()
                .await
                .unwrap()
                .is_none(),
            "the cleanup deletes every hash row"
        );
        assert_eq!(
            storage_version(db).await.unwrap(),
            IndexStorageVersion::LABEL_IDENTITY
        );
    }
}

/// Where a test build's store stands in the label identity migration while
/// the build runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LabelTimeline {
    /// The store stays at one stage for the whole build.
    Fixed(LabelStage),
    /// The store is [`LabelStage::Copying`] when the build starts, and the
    /// copy publishes and cleans up between two of its steps
    /// ([`Self::between_steps`]): steps before read the hash rows, steps
    /// after the exact ones.
    PublishedMidBuild,
}

impl LabelTimeline {
    pub(crate) const ALL: [Self; 4] = [
        Self::Fixed(LabelStage::BeforeCopy),
        Self::Fixed(LabelStage::Copying),
        Self::Fixed(LabelStage::Published),
        Self::PublishedMidBuild,
    ];

    /// The stage the store reaches before the build starts.
    pub(crate) fn start(self) -> LabelStage {
        match self {
            Self::Fixed(stage) => stage,
            Self::PublishedMidBuild => LabelStage::Copying,
        }
    }

    /// Moves `db` as this timeline does between a build's steps.
    pub(crate) async fn between_steps(self, db: &Db) {
        match self {
            Self::Fixed(_) => {}
            Self::PublishedMidBuild => LabelStage::publish(db).await,
        }
    }
}

/// A walk of every exact label row after `after`, or of every one.
async fn exact_rows(
    db: &Db,
    after: Option<&Bytes>,
) -> Result<LabelRowWalk<label::LabelScanPrefix>> {
    LabelRowWalk::open(
        db,
        label::LabelScanPrefix::ALL,
        label::LabelScanPrefix::to_bytes,
        after,
        None,
    )
    .await
}
