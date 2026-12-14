use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use slatedb::object_store::memory::InMemory;
use slatedb::{ByteRangeBounds, Db, DbIterator, DbReadOps, IsolationLevel, KeyValue};

use super::*;
use crate::config::{SecondaryIndexDefinition, TextIndexDefinition, VectorIndexDefinition};
use crate::encoding::v2::values::encode_index_record;
use crate::index_lifecycle::{
    IndexGenerationId, IndexId, IndexOperationId, IndexRevision, IndexStateTransition,
    PhysicalGeneration, VectorGenerationDescriptor, VectorPhysicalIndexId, VectorPhysicalLayout,
};
use crate::search::vector::VectorDistanceMetric;

struct CountingCatalogRead<'a> {
    transaction: &'a slatedb::DbTransaction,
    scans: AtomicUsize,
}

#[async_trait::async_trait]
impl DbReadOps for CountingCatalogRead<'_> {
    async fn get_with_options<K: AsRef<[u8]> + Send>(
        &self,
        key: K,
        options: &slatedb::config::ReadOptions,
    ) -> std::result::Result<Option<Bytes>, slatedb::Error> {
        self.transaction.get_with_options(key, options).await
    }

    async fn multi_get_with_options<K>(
        &self,
        keys: &[K],
        options: &slatedb::config::ReadOptions,
    ) -> std::result::Result<Vec<Option<Bytes>>, slatedb::Error>
    where
        K: AsRef<[u8]> + Send + Sync,
    {
        self.transaction.multi_get_with_options(keys, options).await
    }

    async fn get_key_value_with_options<K: AsRef<[u8]> + Send>(
        &self,
        key: K,
        options: &slatedb::config::ReadOptions,
    ) -> std::result::Result<Option<KeyValue>, slatedb::Error> {
        self.transaction
            .get_key_value_with_options(key, options)
            .await
    }

    async fn scan_with_options<T>(
        &self,
        range: T,
        options: &slatedb::config::ScanOptions,
    ) -> std::result::Result<DbIterator, slatedb::Error>
    where
        T: ByteRangeBounds + Send,
    {
        self.scans.fetch_add(1, Ordering::Relaxed);
        self.transaction.scan_with_options(range, options).await
    }
}

fn building_record(index_id: u64, definition: ValidatedDynamicIndexDefinition) -> IndexRecordV2 {
    let physical = match &definition {
        ValidatedDynamicIndexDefinition::Secondary(_) => PhysicalGeneration::Secondary {
            generation: IndexGenerationId::initial(),
        },
        ValidatedDynamicIndexDefinition::Vector(definition) => PhysicalGeneration::Vector {
            generation: IndexGenerationId::initial(),
            layout: VectorPhysicalLayout::Unpartitioned {
                physical_index_id: VectorPhysicalIndexId::new(index_id + 100)
                    .expect("fixture physical ID is nonzero"),
            },
            descriptor: VectorGenerationDescriptor::for_definition(definition),
        },
        ValidatedDynamicIndexDefinition::Text(_)
        | ValidatedDynamicIndexDefinition::Substring(_) => PhysicalGeneration::Text {
            generation: IndexGenerationId::initial(),
        },
    };
    IndexRecordV2::building(
        IndexId::new(index_id).expect("fixture logical ID is nonzero"),
        definition,
        IndexRevision::initial(),
        physical,
        IndexOperationId::new_v4(),
    )
    .expect("fixture record builds")
}

fn secondary(label: &str) -> ValidatedDynamicIndexDefinition {
    SecondaryIndexDefinition::node_equality(label, "value")
        .expect("secondary fixture validates")
        .try_into()
        .expect("secondary fixture enters V2")
}

fn vector(label: &str) -> ValidatedDynamicIndexDefinition {
    VectorIndexDefinition::new_node(label, "embedding", 3, VectorDistanceMetric::Cosine)
        .expect("vector fixture validates")
        .try_into()
        .expect("vector fixture enters V2")
}

fn text(label: &str) -> ValidatedDynamicIndexDefinition {
    TextIndexDefinition::new_node(label, "body")
        .expect("text fixture validates")
        .try_into()
        .expect("text fixture enters V2")
}

#[tokio::test]
async fn one_scan_classifies_every_family_and_same_snapshot_active_handle() {
    let scope = DataScope::LegacyUnscoped;
    let db = Db::builder("mutation-catalog-one-scan", Arc::new(InMemory::new()))
        .build()
        .await
        .expect("fixture database opens");
    let records = [
        building_record(1, secondary("SecondaryBuilding")),
        building_record(2, secondary("SecondaryActive"))
            .transition(IndexStateTransition::Activate)
            .expect("secondary fixture activates"),
        building_record(3, vector("VectorBuilding")),
        building_record(4, vector("VectorActive"))
            .transition(IndexStateTransition::Activate)
            .expect("vector fixture activates"),
        building_record(5, text("TextBuilding")),
        building_record(6, text("TextActive"))
            .transition(IndexStateTransition::Activate)
            .expect("text fixture activates"),
    ];
    let seed = db
        .begin(IsolationLevel::SerializableSnapshot)
        .expect("seed transaction opens");
    for record in &records {
        seed.put(
            ManagedIndexKey::Data {
                scope,
                kind: ScopedKey::index_record(record.identity().clone()),
            }
            .to_bytes(),
            encode_index_record(record),
        )
        .expect("canonical record stages");
    }
    seed.commit().await.expect("canonical records commit");

    let transaction = db
        .begin(IsolationLevel::SerializableSnapshot)
        .expect("graph transaction opens");
    let counted = CountingCatalogRead {
        transaction: &transaction,
        scans: AtomicUsize::new(0),
    };
    let catalog = MutationIndexCatalog::load(&counted, scope)
        .await
        .expect("one canonical catalog loads");
    assert_eq!(counted.scans.load(Ordering::Relaxed), 1);
    let (active, secondary, vector, text, routes) = catalog.into_components();
    assert_eq!(active.generations().len(), 3);
    assert_eq!(secondary.catalog_entry_count(), 2);
    assert_eq!(vector.catalog_entry_count(), 2);
    assert_eq!(text.catalog_entry_count(), 2);
    assert!(matches!(
        routes.targets_for(&crate::index_lifecycle::graph_mutation::GraphMutationTransition::create(
            scope,
            crate::index_lifecycle::graph_mutation::GraphEntity::node(1),
            crate::index_lifecycle::graph_mutation::CanonicalPropertyRow::new(vec![
                crate::encoding::v2::values::property::Property::string("$label", "TextActive"),
                crate::encoding::v2::values::property::Property::string("body", "routed"),
            ]),
        )),
        RoutedMutationTargets::One(targets)
            if targets == [MutationRouteTarget::TextActive(0)]
    ));
    let vector_row = crate::index_lifecycle::graph_mutation::CanonicalPropertyRow::new(vec![
        crate::encoding::v2::values::property::Property::string("$label", "VectorActive"),
        crate::encoding::v2::values::property::Property::string("embedding", "before"),
        crate::encoding::v2::values::property::Property::string("unrelated", "before"),
    ]);
    let crate::index_lifecycle::graph_mutation::PropertyEditOutcome::Changed(unrelated) =
        crate::index_lifecycle::graph_mutation::GraphMutationTransition::edit(
            scope,
            crate::index_lifecycle::graph_mutation::GraphEntity::node(2),
            vector_row.clone(),
            crate::index_lifecycle::graph_mutation::PropertyEdit::set(
                crate::encoding::v2::values::property::Property::string("unrelated", "after"),
            ),
        )
    else {
        panic!("unrelated fixture changes")
    };
    assert!(matches!(
        routes.targets_for(&unrelated),
        RoutedMutationTargets::None
    ));
    let crate::index_lifecycle::graph_mutation::PropertyEditOutcome::Changed(vector_change) =
        crate::index_lifecycle::graph_mutation::GraphMutationTransition::edit(
            scope,
            crate::index_lifecycle::graph_mutation::GraphEntity::node(2),
            vector_row,
            crate::index_lifecycle::graph_mutation::PropertyEdit::set(
                crate::encoding::v2::values::property::Property::string("embedding", "after"),
            ),
        )
    else {
        panic!("vector fixture changes")
    };
    assert!(matches!(
        routes.targets_for(&vector_change),
        RoutedMutationTargets::One(targets)
            if matches!(targets, [MutationRouteTarget::Vector(_)])
    ));
    assert!(active.generations().iter().all(|handle| records
        .iter()
        .any(|record| handle.matches_record(scope, record))));
    for handle in active.generations() {
        assert_eq!(active.handle(handle.identity()), Some(handle));
    }
    transaction.rollback();
    db.close().await.expect("fixture database closes");
}

/// Only the indexed property of a Building or Active text or vector
/// generation of the same element kind and label refuses a datetime; a
/// text tenant property, a secondary index and every retiring or retired
/// state do not.
#[tokio::test]
async fn datetime_refusals_follow_mutation_routing_states() {
    let scope = DataScope::LegacyUnscoped;
    let db = Db::builder("mutation-catalog-datetime", Arc::new(InMemory::new()))
        .build()
        .await
        .expect("fixture database opens");
    let text_tenant = |label: &str| -> ValidatedDynamicIndexDefinition {
        TextIndexDefinition::new_node(label, "body")
            .and_then(|definition| definition.with_tenant_property("tenant"))
            .expect("text fixture validates")
            .try_into()
            .expect("text fixture enters V2")
    };
    let edge_text: ValidatedDynamicIndexDefinition = TextIndexDefinition::new_edge("Edge", "body")
        .expect("edge text fixture validates")
        .try_into()
        .expect("edge text fixture enters V2");
    let active = |record: IndexRecordV2| {
        record
            .transition(IndexStateTransition::Activate)
            .expect("fixture activates")
    };
    let dropping = |record: IndexRecordV2| {
        active(record)
            .transition(IndexStateTransition::BeginDrop {
                drop_operation_id: IndexOperationId::new_v4(),
            })
            .expect("fixture begins dropping")
    };
    let aborting = |record: IndexRecordV2| {
        record
            .transition(IndexStateTransition::BeginAbort)
            .expect("fixture begins aborting")
    };
    let records = [
        building_record(1, text_tenant("TextBuilding")),
        active(building_record(2, text_tenant("TextActive"))),
        aborting(building_record(3, text("TextAborting"))),
        dropping(building_record(4, text("TextDropping"))),
        dropping(building_record(5, text("TextDropped")))
            .transition(IndexStateTransition::CompleteDrop)
            .expect("fixture drops"),
        aborting(building_record(6, text("TextAbortDropped")))
            .transition(IndexStateTransition::CompleteAbort)
            .expect("fixture completes abort"),
        building_record(7, vector("VectorBuilding")),
        active(building_record(8, vector("VectorActive"))),
        dropping(building_record(9, vector("VectorDropping"))),
        active(building_record(10, secondary("SecondaryActive"))),
        active(building_record(11, edge_text)),
    ];
    let seed = db
        .begin(IsolationLevel::SerializableSnapshot)
        .expect("seed transaction opens");
    for record in &records {
        seed.put(
            ManagedIndexKey::Data {
                scope,
                kind: ScopedKey::index_record(record.identity().clone()),
            }
            .to_bytes(),
            encode_index_record(record),
        )
        .expect("canonical record stages");
    }
    seed.commit().await.expect("canonical records commit");

    let catalog = MutationIndexCatalog::load(&db, scope)
        .await
        .expect("catalog loads");
    let node = super::super::IndexElementKind::Node;
    let edge = super::super::IndexElementKind::Edge;
    let cases = [
        (
            node,
            "TextBuilding",
            "body",
            Some(DatetimeRefusingIndex::Text),
        ),
        (
            node,
            "TextActive",
            "body",
            Some(DatetimeRefusingIndex::Text),
        ),
        (node, "TextBuilding", "tenant", None),
        (node, "TextActive", "tenant", None),
        (node, "TextActive", "other", None),
        (node, "TextAborting", "body", None),
        (node, "TextDropping", "body", None),
        (node, "TextDropped", "body", None),
        (node, "TextAbortDropped", "body", None),
        (
            node,
            "VectorBuilding",
            "embedding",
            Some(DatetimeRefusingIndex::Vector),
        ),
        (
            node,
            "VectorActive",
            "embedding",
            Some(DatetimeRefusingIndex::Vector),
        ),
        (node, "VectorActive", "other", None),
        (node, "VectorDropping", "embedding", None),
        (node, "SecondaryActive", "value", None),
        (node, "Unindexed", "body", None),
        // Element kind and label must both match.
        (edge, "Edge", "body", Some(DatetimeRefusingIndex::Text)),
        (node, "Edge", "body", None),
        (edge, "TextActive", "body", None),
    ];
    for (kind, label, property, expected) in cases {
        assert_eq!(
            catalog
                .datetime_refusal(kind, label, property)
                .expect("refusal resolves"),
            expected,
            "{kind:?} {label}.{property}"
        );
    }
    db.close().await.expect("fixture database closes");
}
