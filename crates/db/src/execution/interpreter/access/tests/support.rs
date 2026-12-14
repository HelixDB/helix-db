//! Shared fixtures for interpreter access contract tests.

use std::num::NonZeroUsize;
pub(super) use std::sync::Arc;

use bytes::Bytes;
pub(super) use helix_ast::expr::Expr;
pub(super) use helix_ast::value::PropertyValue;
pub(super) use helix_planner::{catalog, context, exec, ir, properties};
pub(super) use slatedb::object_store::{memory::InMemory, ObjectStore};
use slatedb::IsolationLevel;

pub(super) use super::super::super::test_support;
pub(super) use super::super::super::{ExecutionScalar, ExecutionValue};
pub(super) use crate::{config, search, HelixDB};

use crate::query_resources::bitmap;

pub(super) fn expand_edge_ids_plan(
    from_param: ir::NonEmptyString,
    direction: ir::ExpandDirection,
    label: ir::ExpandLabelPlan,
) -> exec::ExecutablePlan {
    let access_id = exec::ExecStepId::new(1).expect("positive step id");
    let expand_id = exec::ExecStepId::new(2).expect("positive step id");
    test_support::executable(
        ir::PlanKind::Read,
        vec![
            test_support::step(
                1,
                Vec::new(),
                exec::ExecOp::Access {
                    plan: Box::new(exec::ExecAccessPlan::Node(
                        exec::ExecNodeAccessPlan::FromParam { param: from_param },
                    )),
                },
            ),
            test_support::step(
                2,
                vec![access_id],
                exec::ExecOp::Expand {
                    plan: ir::ExpandPlan {
                        direction,
                        label,
                        output: ir::ExpandOutput::Edges,
                    },
                },
            ),
            test_support::step(
                3,
                vec![expand_id],
                exec::ExecOp::Project {
                    projection: ir::ProjectionPlan::Id,
                },
            ),
        ],
        3,
    )
}

pub(super) async fn run_edge_expand(
    db: &HelixDB,
    from_param: &ir::NonEmptyString,
    from_value: PropertyValue,
    direction: ir::ExpandDirection,
    label: ir::ExpandLabelPlan,
) -> ExecutionValue {
    let plan = expand_edge_ids_plan(from_param.clone(), direction, label);
    db.execute(
        &plan,
        context::ParamBindings::default().with_value(from_param.clone(), from_value),
    )
    .await
    .expect("edge expansion succeeds")
    .last
    .expect("project step returns a value")
}

pub(super) fn edge_access_ids_plan(plan: exec::ExecEdgeAccessPlan) -> exec::ExecutablePlan {
    let access_id = exec::ExecStepId::new(1).expect("positive step id");
    test_support::executable(
        ir::PlanKind::Read,
        vec![
            test_support::step(
                1,
                Vec::new(),
                exec::ExecOp::Access {
                    plan: Box::new(exec::ExecAccessPlan::Edge(plan)),
                },
            ),
            test_support::step(
                2,
                vec![access_id],
                exec::ExecOp::Project {
                    projection: ir::ProjectionPlan::Id,
                },
            ),
        ],
        2,
    )
}

pub(super) async fn run_edge_access(
    db: &HelixDB,
    plan: exec::ExecEdgeAccessPlan,
) -> ExecutionValue {
    run_edge_access_with_params(db, plan, context::ParamBindings::default()).await
}

pub(super) async fn run_edge_access_with_params(
    db: &HelixDB,
    plan: exec::ExecEdgeAccessPlan,
    params: context::ParamBindings,
) -> ExecutionValue {
    db.execute(&edge_access_ids_plan(plan), params)
        .await
        .expect("edge access succeeds")
        .last
        .expect("project step returns a value")
}

pub(super) fn limited_edge_access_ids_plan(
    plan: exec::ExecEdgeAccessPlan,
    limit: usize,
) -> exec::ExecutablePlan {
    let access_id = exec::ExecStepId::new(1).expect("positive step id");
    let limit = properties::PositiveUsize::new(limit).expect("test access limit must be positive");
    test_support::executable(
        ir::PlanKind::Read,
        vec![
            test_support::step(
                1,
                Vec::new(),
                exec::ExecOp::Access {
                    plan: Box::new(exec::ExecAccessPlan::Edge(plan).limited(limit)),
                },
            ),
            test_support::step(
                2,
                vec![access_id],
                exec::ExecOp::Project {
                    projection: ir::ProjectionPlan::Id,
                },
            ),
        ],
        2,
    )
}

pub(super) async fn run_limited_edge_access(
    db: &HelixDB,
    plan: exec::ExecEdgeAccessPlan,
    limit: usize,
) -> ExecutionValue {
    db.execute(
        &limited_edge_access_ids_plan(plan, limit),
        context::ParamBindings::default(),
    )
    .await
    .expect("limited edge access succeeds")
    .last
    .expect("project step returns a value")
}

pub(super) fn node_access_ids_plan(plan: exec::ExecNodeAccessPlan) -> exec::ExecutablePlan {
    let access_id = exec::ExecStepId::new(1).expect("positive step id");
    test_support::executable(
        ir::PlanKind::Read,
        vec![
            test_support::step(
                1,
                Vec::new(),
                exec::ExecOp::Access {
                    plan: Box::new(exec::ExecAccessPlan::Node(plan)),
                },
            ),
            test_support::step(
                2,
                vec![access_id],
                exec::ExecOp::Project {
                    projection: ir::ProjectionPlan::Id,
                },
            ),
        ],
        2,
    )
}

pub(super) fn kv_read_ids_plan(read: exec::KvReadPlan) -> exec::ExecutablePlan {
    let access_id = exec::ExecStepId::new(1).expect("positive step id");
    test_support::executable(
        ir::PlanKind::Read,
        vec![
            test_support::step(1, Vec::new(), exec::ExecOp::KvRead(read)),
            test_support::step(
                2,
                vec![access_id],
                exec::ExecOp::Project {
                    projection: ir::ProjectionPlan::Id,
                },
            ),
        ],
        2,
    )
}

pub(super) fn element_range_scan_ids_plan(
    keyspace: exec::ElementKeyspace,
    start: exec::KvKeyBound,
    end: exec::KvKeyBound,
) -> exec::ExecutablePlan {
    kv_read_ids_plan(exec::KvReadPlan::RangeScan {
        keyspace,
        start,
        end,
        limit: None,
    })
}

pub(super) fn limited_node_access_ids_plan(
    plan: exec::ExecNodeAccessPlan,
    limit: usize,
) -> exec::ExecutablePlan {
    let access_id = exec::ExecStepId::new(1).expect("positive step id");
    let limit = properties::PositiveUsize::new(limit).expect("test access limit must be positive");
    test_support::executable(
        ir::PlanKind::Read,
        vec![
            test_support::step(
                1,
                Vec::new(),
                exec::ExecOp::Access {
                    plan: Box::new(exec::ExecAccessPlan::Node(plan).limited(limit)),
                },
            ),
            test_support::step(
                2,
                vec![access_id],
                exec::ExecOp::Project {
                    projection: ir::ProjectionPlan::Id,
                },
            ),
        ],
        2,
    )
}

pub(super) async fn run_node_access(
    db: &HelixDB,
    plan: exec::ExecNodeAccessPlan,
) -> ExecutionValue {
    run_node_access_with_params(db, plan, context::ParamBindings::default()).await
}

pub(super) async fn run_limited_node_access(
    db: &HelixDB,
    plan: exec::ExecNodeAccessPlan,
    limit: usize,
) -> ExecutionValue {
    run_limited_node_access_with_params(db, plan, limit, context::ParamBindings::default()).await
}

pub(super) async fn run_node_access_with_params(
    db: &HelixDB,
    plan: exec::ExecNodeAccessPlan,
    params: context::ParamBindings,
) -> ExecutionValue {
    db.execute(&node_access_ids_plan(plan), params)
        .await
        .expect("node access succeeds")
        .last
        .expect("project step returns a value")
}

pub(super) async fn run_limited_node_access_with_params(
    db: &HelixDB,
    plan: exec::ExecNodeAccessPlan,
    limit: usize,
    params: context::ParamBindings,
) -> ExecutionValue {
    db.execute(&limited_node_access_ids_plan(plan, limit), params)
        .await
        .expect("limited node access succeeds")
        .last
        .expect("project step returns a value")
}

pub(in crate::execution::interpreter) fn search_index(index_name: &str) -> ir::SearchIndexPlan {
    ir::SearchIndexPlan {
        index_id: test_support::name(index_name),
        tenant: ir::SearchTenantPlan::Unscoped,
    }
}

pub(in crate::execution::interpreter) fn literal_search_limit(value: usize) -> ir::SearchLimitPlan {
    ir::SearchLimitPlan::Literal(NonZeroUsize::new(value).expect("positive search limit"))
}

pub(super) fn range_literal_i64(value: i64) -> ir::RangeIndexValue {
    ir::RangeIndexValue::literal(PropertyValue::I64(value)).expect("range value is indexable")
}

pub(super) fn exclusive_i64_bound(value: i64) -> ir::IndexBound {
    ir::IndexBound::Exclusive(range_literal_i64(value))
}

pub(super) fn exclusive_i64_between(lower: i64, upper: i64) -> ir::IndexRange {
    ir::IndexRange::Between(
        ir::IndexBetweenRange::new(exclusive_i64_bound(lower), exclusive_i64_bound(upper))
            .expect("range bounds are ordered"),
    )
}

pub(super) fn parameterized_i64_between(
    lower: ir::NonEmptyString,
    upper: ir::NonEmptyString,
) -> ir::IndexRange {
    ir::IndexRange::Between(
        ir::IndexBetweenRange::new(
            ir::IndexBound::Inclusive(ir::RangeIndexValue::Param(lower)),
            ir::IndexBound::Exclusive(ir::RangeIndexValue::Param(upper)),
        )
        .expect("dynamic range bounds are valid"),
    )
}

pub(in crate::execution::interpreter) async fn seed_vector_index<D: search::vector::Distance>(
    db: &HelixDB,
    definition: &config::VectorIndexDefinition,
    vectors: &[(u64, Vec<f32>)],
) {
    let definition =
        crate::index_lifecycle::ValidatedVectorIndexDefinition::try_from_runtime(definition)
            .expect("test vector definition satisfies V2 validation");
    let transaction = db
        .inner_db()
        .begin(IsolationLevel::SerializableSnapshot)
        .expect("active generation seed transaction starts");
    let index_id = crate::index_lifecycle::repository::allocate_index_id(&transaction)
        .await
        .expect("test logical index ID allocates");
    let physical_index_id =
        crate::index_lifecycle::repository::allocate_vector_physical_id(&transaction)
            .await
            .expect("test physical vector ID allocates");
    let index_generation = crate::index_lifecycle::IndexGenerationId::initial();
    let record = crate::index_lifecycle::IndexRecordV2::building(
        index_id,
        crate::index_lifecycle::ValidatedDynamicIndexDefinition::Vector(definition.clone()),
        crate::index_lifecycle::IndexRevision::initial(),
        crate::index_lifecycle::PhysicalGeneration::Vector {
            generation: index_generation,
            layout: crate::index_lifecycle::VectorPhysicalLayout::Unpartitioned {
                physical_index_id,
            },
            descriptor: crate::index_lifecycle::VectorGenerationDescriptor::for_definition(
                &definition,
            ),
        },
        crate::index_lifecycle::IndexOperationId::new_v4(),
    )
    .expect("test building vector record is valid")
    .transition(crate::index_lifecycle::IndexStateTransition::Activate)
    .expect("test vector generation activates");
    let active = crate::index_lifecycle::ActiveIndexHandle::try_from_record(
        crate::encoding::v2::keys::scope::DataScope::LegacyUnscoped,
        &record,
    )
    .expect("active test vector record projects a handle");
    let generation = search::vector::ValidatedVectorGenerationHandle::try_from_active::<D>(
        &active,
        physical_index_id,
    )
    .expect("test distance matches the canonical vector definition");
    let index = search::vector::VectorIndex::<D>::from_generation(&generation);
    index
        .create(
            &transaction,
            search::vector::VectorIndexConfig::from_v2_definition(
                &definition,
                generation.physical_name(),
            ),
        )
        .await
        .expect("V2 vector index creates");
    for (entity_id, vector) in vectors {
        index
            .insert(&transaction, *entity_id, vector)
            .await
            .expect("vector inserts");
    }
    let key = crate::encoding::v2::keys::ManagedIndexKey::Data {
        scope: crate::encoding::v2::keys::scope::DataScope::LegacyUnscoped,
        kind: crate::encoding::v2::keys::ScopedKey::index_record(record.identity().clone()),
    }
    .to_bytes();
    transaction
        .put(
            key,
            crate::encoding::v2::values::encode_index_record(&record),
        )
        .expect("active canonical vector row stages");
    transaction
        .commit()
        .await
        .expect("active generation seed commits");
}

pub(super) async fn seed_text_manifest(
    db: &HelixDB,
    store: &Arc<dyn ObjectStore>,
    database: &str,
    definition: &config::TextIndexDefinition,
    index_name: &str,
    documents: &[search::text::TextDocumentInput],
) {
    let manifest = search::text::persist_documents_as_manifest(
        store, database, definition, index_name, documents,
    )
    .await
    .expect("manifest persists")
    .expect("documents produce a manifest");
    let txn = db
        .inner_db()
        .begin(IsolationLevel::Snapshot)
        .expect("manifest transaction starts");
    txn.put(
        search::make_text_index_manifest_key(index_name),
        Bytes::from(serde_json::to_vec(&manifest).expect("manifest serializes")),
    )
    .expect("manifest row writes");
    txn.commit().await.expect("manifest commits");
}

pub(in crate::execution::interpreter) async fn seed_managed_text_index(
    db: &HelixDB,
    definition: &config::TextIndexDefinition,
    documents: &[search::text::TextDocumentInput],
) -> crate::encoding::v2::keys::TextManifestRootKey {
    let index_name = search::text_index_name(
        definition.element_type(),
        definition.label(),
        definition.property(),
    );
    let manifest = search::text::persist_documents_as_manifest(
        db.object_store(),
        db.path(),
        definition,
        &index_name,
        documents,
    )
    .await
    .expect("managed text fixture split persists")
    .expect("managed text fixture documents produce a split");
    let splits = manifest
        .split_refs()
        .iter()
        .map(|split| {
            crate::index_lifecycle::work::SplitRef::try_new(
                crate::index_lifecycle::work::BlobRef::new(
                    split.blob.sha256,
                    split.blob.size_bytes,
                ),
                split.footer_offset,
                split.footer_len,
                split.hotcache_len,
                split.total_size_bytes,
                crate::index_lifecycle::work::SplitPruning::Unavailable,
            )
            .expect("managed text fixture split validates")
        })
        .collect::<Vec<_>>();
    let transaction = db
        .inner_db()
        .begin(IsolationLevel::SerializableSnapshot)
        .expect("managed text fixture transaction starts");
    let index_id = crate::index_lifecycle::repository::allocate_index_id(&transaction)
        .await
        .expect("managed text fixture index ID allocates");
    let generation = crate::index_lifecycle::IndexGenerationId::initial();
    let validated =
        crate::index_lifecycle::ValidatedTextIndexDefinition::try_from_runtime(definition)
            .expect("managed text fixture definition validates");
    let record = crate::index_lifecycle::IndexRecordV2::building(
        index_id,
        crate::index_lifecycle::ValidatedDynamicIndexDefinition::Text(validated),
        crate::index_lifecycle::IndexRevision::initial(),
        crate::index_lifecycle::PhysicalGeneration::Text { generation },
        crate::index_lifecycle::IndexOperationId::new_v4(),
    )
    .expect("managed text fixture starts building")
    .transition(crate::index_lifecycle::IndexStateTransition::Activate)
    .expect("managed text fixture activates");
    let scope = crate::encoding::v2::keys::scope::DataScope::LegacyUnscoped;
    transaction
        .put(
            crate::encoding::v2::keys::ManagedIndexKey::Data {
                scope,
                kind: crate::encoding::v2::keys::ScopedKey::index_record(record.identity().clone()),
            }
            .to_bytes(),
            crate::encoding::v2::values::encode_index_record(&record),
        )
        .expect("managed text Active record stages");
    let partition = crate::index_lifecycle::work::TextPartition::Unpartitioned;
    let root = crate::encoding::v2::keys::TextManifestRootKey {
        index_id,
        generation,
        partition: partition.fingerprint(),
    };
    let split_count = u64::try_from(splits.len()).expect("fixture split count fits u64");
    transaction
        .put(
            crate::encoding::v2::keys::ManagedIndexKey::Data {
                scope,
                kind: crate::encoding::v2::keys::ScopedKey::TextManifestRoot(root),
            }
            .to_bytes(),
            crate::encoding::v2::values::encode_manifest_root(
                &crate::index_lifecycle::work::TextManifestRootValue::try_new(
                    index_id,
                    generation,
                    partition.clone(),
                    crate::index_lifecycle::TextManifestRevision::new(2)
                        .expect("one prepared page advances the root revision"),
                    1,
                    split_count,
                )
                .expect("managed text root validates"),
            ),
        )
        .expect("managed text root stages");
    transaction
        .put(
            crate::encoding::v2::keys::ManagedIndexKey::Data {
                scope,
                kind: crate::encoding::v2::keys::ScopedKey::TextManifestPage(
                    crate::encoding::v2::keys::TextManifestPageKey { root, page: 0 },
                ),
            }
            .to_bytes(),
            crate::encoding::v2::values::encode_manifest_page(
                &crate::index_lifecycle::work::TextManifestPageValue::try_new(
                    index_id,
                    generation,
                    partition.clone(),
                    0,
                    splits,
                )
                .expect("managed text page validates"),
            ),
        )
        .expect("managed text page stages");
    let mut statistics =
        crate::index_lifecycle::text::statistics::PreparedTextStatisticsBatch::default();
    for document in documents {
        let entity = crate::encoding::v2::keys::IndexEntity {
            kind: match definition.element_type() {
                config::TextElementType::Node => crate::index_lifecycle::IndexElementKind::Node,
                config::TextElementType::Edge => crate::index_lifecycle::IndexElementKind::Edge,
            },
            id: crate::index_lifecycle::IndexEntityId::new(document.entity_id),
        };
        let contribution = crate::index_lifecycle::text::statistics::present_contribution(
            definition.analyzer(),
            partition.clone(),
            &document.text,
        )
        .expect("managed text fixture contribution validates");
        let transition = crate::index_lifecycle::text::statistics::prepare_source_scan_in_batch(
            &transaction,
            &statistics,
            scope,
            index_id,
            generation,
            entity,
            contribution,
        )
        .await
        .expect("managed text fixture statistics prepare")
        .expect("fresh fixture entity has no statistics marker");
        statistics
            .push(transition)
            .expect("managed text fixture statistics compose");
        transaction
            .put(
                crate::encoding::v2::keys::ManagedIndexKey::Data {
                    scope,
                    kind: crate::encoding::v2::keys::ScopedKey::TextEntityState(
                        crate::encoding::v2::keys::TextEntityStateKey { root, entity },
                    ),
                }
                .to_bytes(),
                crate::encoding::v2::values::encode_text_entity_state(
                    &crate::index_lifecycle::work::TextEntityStateValue {
                        index_id,
                        generation,
                        partition: partition.clone(),
                        entity_kind: entity.kind,
                        entity_id: entity.id,
                        logical_version: crate::index_lifecycle::TextLogicalVersion::initial(),
                        live: true,
                    },
                ),
            )
            .expect("managed text live state stages");
    }
    statistics
        .validate(&transaction)
        .await
        .expect("managed text fixture statistics validate");
    statistics
        .stage_validated(&transaction)
        .expect("managed text fixture statistics stage");
    transaction
        .commit()
        .await
        .expect("managed text fixture commits");
    root
}

impl super::super::EdgeCursor {
    /// Drains the cursor into one bitmap, keeping only IDs in `filter`.
    pub(in crate::execution::interpreter) async fn collect(
        mut self,
        context: &super::super::super::ExecutionContext<'_>,
        filter: Option<&roaring::RoaringTreemap>,
    ) -> crate::error::Result<bitmap::Bitmap> {
        let mut output = bitmap::Builder::new(context.row_memory.as_ref())?;
        loop {
            let Some((batch, next)) = Box::pin(self.next_batch(context)).await? else {
                break;
            };
            self = next;
            for id in batch.ids() {
                if filter.is_none_or(|filter| filter.contains(*id)) {
                    output.insert(*id)?;
                }
            }
        }
        Ok(output.finish())
    }
}

impl super::super::super::ExecutionContext<'_> {
    /// Every edge candidate the edge cursor yields for one source node,
    /// collected into one bitmap.
    pub(in crate::execution::interpreter) async fn expand_edge_candidate_ids(
        &self,
        node_id: u64,
        direction: ir::ExpandDirection,
        label: &ir::ExpandLabelPlan,
        target: Option<u64>,
        batch_size: usize,
    ) -> crate::error::Result<bitmap::Bitmap> {
        Box::pin(super::super::EdgeCursor::new(
            self, node_id, direction, label, target, batch_size,
        ))
        .await?
        .collect(self, None)
        .await
    }
}
