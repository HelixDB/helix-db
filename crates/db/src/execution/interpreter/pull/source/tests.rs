use super::*;
use bytes::Bytes;
use std::sync::atomic::Ordering;

#[tokio::test]
async fn label_scan_rows_are_not_rechecked() {
    let db = test_support::open_db("pull-label-scan-trust").await;
    let mut nodes = Vec::new();
    for _ in 0..5 {
        nodes.push(test_support::add_node_with_properties(&db, "User", Vec::new()).await);
    }
    test_support::add_node_with_properties(&db, "Other", Vec::new()).await;
    let mut edges = Vec::new();
    for _ in 0..3 {
        edges.push(
            test_support::add_edge_with_properties(&db, nodes[0], nodes[1], "LINK", Vec::new())
                .await,
        );
    }
    for (plan, expected) in [
        (
            exec::ExecAccessPlan::Node(exec::ExecNodeAccessPlan::LabelScan {
                label: test_support::name("User"),
            }),
            nodes,
        ),
        (
            exec::ExecAccessPlan::Edge(exec::ExecEdgeAccessPlan::LabelScan {
                label: test_support::name("LINK"),
            }),
            edges,
        ),
    ] {
        let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
        ctx.enable_request_read_view().await.unwrap();
        let mut source = Source::new(&ctx, Plan::Access(&plan)).unwrap();
        let mut actual = Vec::new();
        while let Some(value) = source.next(&mut ctx).await.unwrap() {
            actual.extend(
                ctx.stream_rows(value, "test")
                    .unwrap()
                    .into_iter()
                    .map(|row| row.current.unwrap().id()),
            );
        }
        assert_eq!(actual, expected);
        // The label bitmap is trusted: no record is read to emit an ID.
        let work = ctx.pull_work.snapshot();
        assert_eq!(work.raw_gets, 0);
        assert_eq!(work.multi_get_keys, 0);
    }
}

#[tokio::test]
async fn unverified_ids_are_checked_in_record_batches() {
    let db = test_support::open_db("pull-unverified-id-batches").await;
    let mut existing = Vec::new();
    for _ in 0..300 {
        existing.push(test_support::add_node_with_properties(&db, "User", Vec::new()).await);
    }
    let missing = |n: u64| existing[existing.len() - 1] + 1_000 + n;
    // Every third ID was never written, as if deleted.
    let ids = existing
        .iter()
        .enumerate()
        .flat_map(|(n, id)| core::iter::once(*id).chain((n % 3 == 0).then(|| missing(n as u64))))
        .collect::<Vec<_>>();

    let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
    ctx.enable_request_read_view().await.unwrap();
    let mut source = Source::ids(ids.clone(), exec::ElementKeyspace::NodeProperty, false);
    let mut actual = Vec::new();
    while let Some(value) = source.next(&mut ctx).await.unwrap() {
        actual.extend(
            ctx.stream_rows(value, "test")
                .unwrap()
                .into_iter()
                .map(|row| row.current.unwrap().id()),
        );
    }
    assert_eq!(actual, existing);
    let work = ctx.pull_work.snapshot();
    assert_eq!(work.raw_gets, 0);
    assert_eq!(work.multi_get_keys, ids.len());
    assert_eq!(work.source_visits, ids.len());

    // With unknown demand the checks grow from one ID: a consumer that
    // stops after one row reads one record, after two rows nine.
    let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
    ctx.enable_request_read_view().await.unwrap();
    let mut source = Source::ids(ids.clone(), exec::ElementKeyspace::NodeProperty, false);
    assert!(source.next(&mut ctx).await.unwrap().is_some());
    assert_eq!(ctx.pull_work.snapshot().multi_get_keys, 1);
    // The second ID is missing; the third exists.
    assert!(source.next(&mut ctx).await.unwrap().is_some());
    assert_eq!(ctx.pull_work.snapshot().multi_get_keys, 1 + 8);

    // An access-local limit still applies at the ID boundary: the first
    // three IDs are read, one of them missing, and nothing more.
    let param = test_support::name("ids");
    let limited = exec::ExecAccessPlan::Node(exec::ExecNodeAccessPlan::FromParam {
        param: param.clone(),
    })
    .limited_by(exec::ExecAccessLimit::Static(
        properties::PositiveUsize::new(3).unwrap(),
    ));
    let mut ctx = ExecutionContext::new(
        &db,
        context::ParamBindings::default().with_value(
            param,
            helix_ast::value::PropertyValue::I64Array(ids.iter().map(|id| *id as i64).collect()),
        ),
    );
    ctx.enable_request_read_view().await.unwrap();
    let mut source = Source::new(&ctx, Plan::Access(&limited)).unwrap();
    let mut actual = Vec::new();
    while let Some(value) = source.next(&mut ctx).await.unwrap() {
        actual.extend(
            ctx.stream_rows(value, "test")
                .unwrap()
                .into_iter()
                .map(|row| row.current.unwrap().id()),
        );
    }
    assert_eq!(actual, vec![existing[0], existing[1]]);
    assert_eq!(ctx.pull_work.snapshot().multi_get_keys, 3);
}

#[tokio::test]
async fn bitmap_sources_keep_compressed_iterators_for_bounded_and_unknown_demand() {
    use helix_ast::value::PropertyValue;
    use helix_planner::catalog;
    let db = test_support::open_db_with_config(
        test_support::in_memory_config("pull-bitmap-retention")
            .with_equality_index("User", "kind")
            .with_edge_equality_index("LINK", "kind"),
    )
    .await;
    let mut nodes = Vec::new();
    let mut edges = Vec::new();
    for _ in 0..128 {
        nodes.push(
            test_support::add_node_with_properties(
                &db,
                "User",
                vec![("kind", PropertyValue::from("match"))],
            )
            .await,
        );
    }
    for _ in 0..128 {
        edges.push(
            test_support::add_edge_with_properties(
                &db,
                nodes[0],
                nodes[1],
                "LINK",
                vec![("kind", PropertyValue::from("match"))],
            )
            .await,
        );
    }
    let key = catalog::ScopedPropertyKey::try_new("User", "kind").unwrap();
    let edge_key = catalog::ScopedPropertyKey::try_new("LINK", "kind").unwrap();
    let index = catalog::NodeEqualityIndexMeta::new(test_support::name("node_eq:User:kind"));
    let edge_index = catalog::EdgeEqualityIndexMeta::new(test_support::name("edge_eq:LINK:kind"));
    let param = test_support::name("kind");
    let values =
        ir::RuntimeEqualitySet::new(param.clone(), std::num::NonZeroUsize::new(2).unwrap());
    let value = exec::ExecIndexedEqualityValue::try_from(
        ir::SecondaryIndexLiteral::new(PropertyValue::from("match")).unwrap(),
    )
    .unwrap();
    let plans = [
        (
            exec::ExecAccessPlan::Node(exec::ExecNodeAccessPlan::LabelScan {
                label: test_support::name("User"),
            }),
            &nodes,
        ),
        (
            exec::ExecAccessPlan::Edge(exec::ExecEdgeAccessPlan::LabelScan {
                label: test_support::name("LINK"),
            }),
            &edges,
        ),
        (
            exec::ExecAccessPlan::Node(exec::ExecNodeAccessPlan::Bitmap {
                bitmap: exec::ExecNodeBitmapExpr::PointRead {
                    index: index.clone().try_into().unwrap(),
                    key: key.clone(),
                    value: value.clone(),
                },
            }),
            &nodes,
        ),
        (
            exec::ExecAccessPlan::Edge(exec::ExecEdgeAccessPlan::Bitmap {
                bitmap: exec::ExecEdgeBitmapExpr::PointRead {
                    index: exec::ExecEdgeNonUniqueEqualityIndex::try_from(edge_index.clone())
                        .unwrap(),
                    key: edge_key.clone(),
                    value,
                },
            }),
            &edges,
        ),
        (
            exec::ExecAccessPlan::Node(exec::ExecNodeAccessPlan::DynamicEquality {
                index: index.clone(),
                key: key.clone(),
                param: param.clone(),
            }),
            &nodes,
        ),
        (
            exec::ExecAccessPlan::Edge(exec::ExecEdgeAccessPlan::DynamicEquality {
                index: edge_index.clone(),
                key: edge_key.clone(),
                param: param.clone(),
            }),
            &edges,
        ),
        (
            exec::ExecAccessPlan::Node(exec::ExecNodeAccessPlan::DynamicMembership {
                index,
                key,
                values: values.clone(),
            }),
            &nodes,
        ),
        (
            exec::ExecAccessPlan::Edge(exec::ExecEdgeAccessPlan::DynamicMembership {
                index: edge_index,
                key: edge_key,
                values,
            }),
            &edges,
        ),
    ];
    for (plan, expected) in plans {
        let membership = matches!(
            plan,
            exec::ExecAccessPlan::Node(exec::ExecNodeAccessPlan::DynamicMembership { .. })
                | exec::ExecAccessPlan::Edge(exec::ExecEdgeAccessPlan::DynamicMembership { .. })
        );
        for take in [0, 1, 7, 256] {
            let params = context::ParamBindings::default().with_value(
                param.clone(),
                if membership {
                    PropertyValue::StringArray(vec!["match".into()])
                } else {
                    PropertyValue::from("match")
                },
            );
            let mut ctx = ExecutionContext::new(&db, params);
            ctx.enable_request_read_view().await.unwrap();
            let limit = properties::PositiveUsize::new(take)
                .map_or(exec::ExecAccessLimit::Zero, exec::ExecAccessLimit::Static);
            let access = plan.clone().limited_by(limit);
            let mut source = Source::new(&ctx, Plan::Access(&access)).unwrap();
            let mut actual = Vec::new();
            while let Some(value) = source.next(&mut ctx).await.unwrap() {
                assert!(matches!(
                    source.state,
                    State::Ids {
                        ids: Ids::Bitmap(_),
                        ..
                    }
                ));
                actual.extend(
                    ctx.stream_rows(value, "test")
                        .unwrap()
                        .into_iter()
                        .map(|row| row.current.unwrap().id()),
                );
            }
            assert_eq!(
                actual,
                expected.iter().take(take).copied().collect::<Vec<_>>()
            );
            assert_eq!(
                ctx.pull_work.snapshot().source_visits,
                expected.len().min(take)
            );
            // Unknown downstream demand must retain the same compressed
            // representation; stopping after one item must not expand it.
            let mut source = Source::new(&ctx, Plan::Access(&plan)).unwrap();
            assert!(source.next(&mut ctx).await.unwrap().is_some());
            assert!(matches!(
                source.state,
                State::Ids {
                    ids: Ids::Bitmap(_),
                    ..
                }
            ));
            let count = match &plan {
                exec::ExecAccessPlan::Node(exec::ExecNodeAccessPlan::DynamicEquality {
                    index,
                    key,
                    param,
                }) => Some(exec::ExecCountCursorPlan::NodeDynamicEquality {
                    index: index.clone(),
                    key: key.clone(),
                    param: param.clone(),
                }),
                exec::ExecAccessPlan::Edge(exec::ExecEdgeAccessPlan::DynamicEquality {
                    index,
                    key,
                    param,
                }) => Some(exec::ExecCountCursorPlan::EdgeDynamicEquality {
                    index: index.clone(),
                    key: key.clone(),
                    param: param.clone(),
                }),
                exec::ExecAccessPlan::Node(exec::ExecNodeAccessPlan::DynamicMembership {
                    index,
                    key,
                    values,
                }) => Some(exec::ExecCountCursorPlan::NodeDynamicMembership {
                    index: index.clone(),
                    key: key.clone(),
                    values: values.clone(),
                }),
                exec::ExecAccessPlan::Edge(exec::ExecEdgeAccessPlan::DynamicMembership {
                    index,
                    key,
                    values,
                }) => Some(exec::ExecCountCursorPlan::EdgeDynamicMembership {
                    index: index.clone(),
                    key: key.clone(),
                    values: values.clone(),
                }),
                exec::ExecAccessPlan::Node(_)
                | exec::ExecAccessPlan::Edge(_)
                | exec::ExecAccessPlan::Limited(_) => None,
            };
            let before = ctx.pull_work.snapshot().source_visits;
            let Some(count) = count else {
                ctx.close_request_read_view().unwrap();
                continue;
            };
            assert_eq!(
                ctx.pull_count_cardinality(&count, &mut None, 0, Some(take))
                    .await
                    .unwrap(),
                expected.len().min(take)
            );
            assert_eq!(
                ctx.pull_work.snapshot().source_visits - before,
                expected.len().min(take)
            );
            ctx.close_request_read_view().unwrap();
        }
    }
    for plan in [
        exec::ExecCountCursorPlan::NodeLabelBitmap(test_support::name("User")),
        exec::ExecCountCursorPlan::EdgeLabelBitmap(test_support::name("LINK")),
    ] {
        let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
        ctx.enable_request_read_view().await.unwrap();
        assert_eq!(
            ctx.pull_count_cardinality(&plan, &mut None, 0, Some(1))
                .await
                .unwrap(),
            1
        );
        assert_eq!(ctx.pull_work.snapshot().source_visits, 1);
        ctx.close_request_read_view().unwrap();
    }
    for keyspace in [
        exec::ElementKeyspace::NodeProperty,
        exec::ElementKeyspace::EdgeEndpoints,
    ] {
        let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
        let mut source = Source::bitmap(
            crate::query_resources::bitmap::Bitmap::empty(None).unwrap(),
            keyspace,
            false,
        );
        assert!(source.next(&mut ctx).await.unwrap().is_none());
        assert_eq!(ctx.pull_work.snapshot().source_visits, 0);
    }
    db.close().await.unwrap();
}
#[tokio::test]
async fn bounded_reverse_ranges_preserve_retention_membership_and_stale_refill() {
    use crate::encoding::keys;
    use helix_ast::{index::RangeIndexDirection, value::PropertyValue};
    use helix_planner::catalog;
    for direction in [RangeIndexDirection::Asc, RangeIndexDirection::Desc] {
        let config = test_support::in_memory_config("bounded-reverse-range");
        let config = match direction {
            RangeIndexDirection::Asc => config
                .with_range_index("User", "score")
                .with_edge_range_index("LINK", "score"),
            RangeIndexDirection::Desc => config
                .with_range_desc_index("User", "score")
                .with_edge_range_desc_index("LINK", "score"),
        };
        let db = test_support::open_db_with_config(config).await;
        let mut nodes = Vec::new();
        let mut edges = Vec::new();
        for _ in 0..16 {
            nodes.push(
                test_support::add_node_with_properties(
                    &db,
                    "User",
                    vec![("score", PropertyValue::I64(10))],
                )
                .await,
            );
        }
        for _ in 0..16 {
            edges.push(
                test_support::add_edge_with_properties(
                    &db,
                    nodes[0],
                    nodes[1],
                    "LINK",
                    vec![("score", PropertyValue::I64(10))],
                )
                .await,
            );
        }
        for (keyspace, label, ids) in [
            (exec::ElementKeyspace::NodeProperty, "User", nodes),
            (exec::ElementKeyspace::EdgeEndpoints, "LINK", edges),
        ] {
            // Leave a stale index entry at the first ascending-ID tie.
            let key = keys::DataKey::Data {
                scope: keys::scope::DataScope::LegacyUnscoped,
                kind: match keyspace {
                    exec::ElementKeyspace::NodeProperty => {
                        keys::DataKeyKind::NodeProperty(keys::NodePropertyKey::new(ids[0]))
                    }
                    exec::ElementKeyspace::EdgeEndpoints => {
                        keys::DataKeyKind::EdgePropertyById(keys::EdgePropertyByIdKey::new(ids[0]))
                    }
                },
            }
            .to_bytes();
            db.inner_db().delete(key).await.unwrap();
            let key =
                catalog::ScopedPropertyDirectionKey::try_new(label, "score", direction).unwrap();
            // Exercise node and edge secondary-set access in a request
            // snapshot, not just the shared preparation helper.
            let family = match keyspace {
                exec::ElementKeyspace::NodeProperty => "node_range",
                exec::ElementKeyspace::EdgeEndpoints => "edge_range",
            };
            let index_name = test_support::name(&format!("{family}:{label}:score:{direction:?}"));
            let access = match keyspace {
                exec::ElementKeyspace::NodeProperty => {
                    exec::ExecAccessPlan::Node(exec::ExecNodeAccessPlan::SecondarySet {
                        set: exec::ExecNodeSecondarySetPlan::Range(
                            exec::ExecNodeSecondaryRangePlan {
                                index: catalog::NodeRangeIndexMeta::new(index_name),
                                key: key.clone(),
                                range: ir::IndexRange::All,
                                iteration: ir::RangeScanIteration::Reverse,
                            },
                        ),
                    })
                }
                exec::ElementKeyspace::EdgeEndpoints => {
                    exec::ExecAccessPlan::Edge(exec::ExecEdgeAccessPlan::SecondarySet {
                        set: exec::ExecEdgeSecondarySetPlan::Range(
                            exec::ExecEdgeSecondaryRangePlan {
                                index: catalog::EdgeRangeIndexMeta::new(index_name),
                                key: key.clone(),
                                range: ir::IndexRange::All,
                                iteration: ir::RangeScanIteration::Reverse,
                            },
                        ),
                    })
                }
            }
            .limited_by(exec::ExecAccessLimit::Static(
                properties::PositiveUsize::new(1).unwrap(),
            ));
            let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
            ctx.enable_request_read_view().await.unwrap();
            let result = ctx.execute_access(&access).await.unwrap();
            ctx.close_request_read_view().unwrap();
            assert_eq!(
                ctx.stream_rows(result, "test").unwrap()[0]
                    .current
                    .as_ref()
                    .unwrap()
                    .id(),
                ids[1]
            );
            assert!(ctx.range_reads.peak.load(Ordering::Relaxed) <= 1);
            // Empty intersections must not visit or buffer even one range entry.
            for iteration in [
                ir::RangeScanIteration::Forward,
                ir::RangeScanIteration::Reverse,
            ] {
                for remaining in [Demand::All, Demand::take(1)] {
                    let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
                    ctx.enable_request_read_view().await.unwrap();
                    let mut source = Source {
                        plan: Plan::Prepared,
                        state: State::Done,
                        remaining,
                        buffers: view::Buffers::default(),
                        scanned: None,
                    };
                    source.state = source
                        .open_range(
                            &ctx,
                            keyspace,
                            &key,
                            &ir::IndexRange::All,
                            iteration,
                            vec![
                                crate::query_resources::bitmap::Bitmap::retain_legacy(
                                    ids.iter().copied().collect(),
                                    None,
                                )
                                .unwrap(),
                                crate::query_resources::bitmap::Bitmap::empty(None).unwrap(),
                            ],
                        )
                        .await
                        .unwrap();
                    assert!(matches!(source.state, State::Done));
                    assert!(source.next(&mut ctx).await.unwrap().is_none());
                    let element = match keyspace {
                        exec::ElementKeyspace::NodeProperty => {
                            crate::index_lifecycle::IndexElementKind::Node
                        }
                        exec::ElementKeyspace::EdgeEndpoints => {
                            crate::index_lifecycle::IndexElementKind::Edge
                        }
                    };
                    let mut cursor = ctx
                        .open_range_cursor(element, &key, &ir::IndexRange::All, iteration)
                        .await
                        .unwrap()
                        .with_membership(vec![
                            crate::query_resources::bitmap::Bitmap::empty(None).unwrap()
                        ]);
                    // Also cover direct cursor users and repeated polls of an exhausted cursor.
                    for _ in 0..2 {
                        assert!(ctx.next_range_cursor(&mut cursor).await.unwrap().is_none());
                    }
                    assert_eq!(ctx.range_reads.entries.load(Ordering::Relaxed), 0);
                    assert_eq!(ctx.range_reads.reads.load(Ordering::Relaxed), 0);
                    assert_eq!(ctx.range_reads.peak.load(Ordering::Relaxed), 0);
                    ctx.close_request_read_view().unwrap();
                }
            }
            for membership in [
                Vec::new(),
                vec![ids
                    .iter()
                    .step_by(2)
                    .copied()
                    .collect::<roaring::RoaringTreemap>()],
                vec![roaring::RoaringTreemap::new()],
            ] {
                for take in [1, 3, 20] {
                    let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
                    let mut source = Source {
                        plan: Plan::Prepared,
                        state: State::Done,
                        remaining: Demand::take(take),
                        buffers: view::Buffers::default(),
                        scanned: None,
                    };
                    source.state = source
                        .open_range(
                            &ctx,
                            keyspace,
                            &key,
                            &ir::IndexRange::All,
                            ir::RangeScanIteration::Reverse,
                            membership
                                .iter()
                                .cloned()
                                .map(|ids| {
                                    crate::query_resources::bitmap::Bitmap::retain_legacy(ids, None)
                                        .unwrap()
                                })
                                .collect(),
                        )
                        .await
                        .unwrap();
                    let mut actual = Vec::new();
                    while let Some(value) = source.next(&mut ctx).await.unwrap() {
                        actual.extend(
                            ctx.stream_rows(value, "test")
                                .unwrap()
                                .into_iter()
                                .map(|row| row.current.unwrap().id()),
                        );
                    }
                    let expected = ids
                        .iter()
                        .skip(1)
                        .copied()
                        .filter(|id| membership.iter().all(|set| set.contains(*id)))
                        .take(take)
                        .collect::<Vec<_>>();
                    assert_eq!(actual, expected);
                    assert!(ctx.range_reads.peak.load(Ordering::Relaxed) <= take);
                }
            }
        }
        db.close().await.unwrap();
    }
}

/// Rows written straight to the node keyspace: varied value types,
/// duplicate and dotted names, an empty row and a large payload.
async fn scan_predicate_fixture(db: &crate::HelixDB) {
    use crate::encoding::property::{
        encode_properties, property_value::PropertyValue as V, Property,
    };
    let object = |score: i64| V::Object([("score".to_string(), V::I64(score))].into());
    let rows = [
        vec![
            Property::string("$label", "User"),
            Property::string("status", "active"),
            Property::i64("score", 5),
            Property::new("meta", object(9)),
        ],
        vec![
            Property::string("$label", "User"),
            Property::string("status", "inactive"),
            Property::f64("score", 7.5),
        ],
        vec![
            Property::string("status", "active"),
            Property::f32_array("embedding", vec![0.5; 1536]),
            Property::i64("score", 11),
            Property::string("status", "inactive"),
        ],
        vec![
            Property::string("$label", "User"),
            Property::new("score", V::Null),
        ],
        Vec::new(),
        vec![
            Property::string("status", "active"),
            Property::i64("meta.score", 1),
            Property::new("meta", object(3)),
        ],
        vec![
            Property::string("status", "inactive"),
            Property::string("status", "active"),
            Property::bytes("blob", vec![1; 4096]),
        ],
    ];
    for (id, properties) in (1_u64..).zip(rows) {
        db.inner_db()
            .put(
                keys::DataKey::Data {
                    scope: keys::scope::DataScope::LegacyUnscoped,
                    kind: keys::DataKeyKind::NodeProperty(keys::NodePropertyKey::new(id)),
                }
                .to_bytes(),
                encode_properties(&properties),
            )
            .await
            .unwrap();
    }
}

/// Predicates over the fixture with the node IDs they select.
fn scan_predicate_cases() -> Vec<(helix_ast::expr::Predicate, Vec<u64>)> {
    use helix_ast::expr::Predicate as P;
    vec![
        (P::eq("status", "active"), vec![1, 3, 6]),
        (P::gt("score", 6_i64), vec![2, 3]),
        (P::eq("meta.score", 9_i64), vec![1]),
        (P::eq("meta.score", 1_i64), vec![6]),
        (P::is_null("status"), vec![4, 5]),
        (P::is_not_null("embedding"), vec![3]),
        (
            P::and(vec![P::eq("status", "active"), P::gt("score", 6_i64)]),
            vec![3],
        ),
        (
            P::or(vec![P::eq("status", "inactive"), P::is_null("score")]),
            vec![2, 4, 5, 6, 7],
        ),
        (P::eq("$id", 2_i64), vec![2]),
        (P::not(P::eq("status", "active")), vec![2, 4, 5, 7]),
    ]
}

fn node_scan_plan(predicate: helix_ast::expr::Predicate) -> exec::ExecAccessPlan {
    exec::ExecAccessPlan::Node(exec::ExecNodeAccessPlan::AuthoritativeScan {
        predicate: exec::ExecNodeAuthoritativeScanPredicate::Predicate(
            ir::PredicatePlan::new(predicate).unwrap(),
        ),
    })
}

async fn scan_ids(ctx: &mut ExecutionContext<'_>, plan: &exec::ExecAccessPlan) -> Result<Vec<u64>> {
    let mut source = Source::new(ctx, Plan::Access(plan))?;
    let mut ids = Vec::new();
    while let Some(value) = source.next(ctx).await? {
        ids.extend(
            ctx.stream_rows(value, "test")?
                .into_iter()
                .map(|row| row.current.unwrap().id()),
        );
    }
    Ok(ids)
}

#[tokio::test]
async fn authoritative_scan_predicates_select_exactly_the_stored_matches() {
    let db = test_support::open_db("pull-scan-predicate-golden").await;
    scan_predicate_fixture(&db).await;
    for (predicate, expected) in scan_predicate_cases() {
        let plan = node_scan_plan(predicate.clone());
        let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
        ctx.enable_request_read_view().await.unwrap();
        assert_eq!(
            scan_ids(&mut ctx, &plan).await.unwrap(),
            expected,
            "{predicate:?}"
        );
        assert_eq!(ctx.pull_work.snapshot().source_visits, 7);
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn authoritative_scan_reports_a_corrupt_row_only_when_a_predicate_reads_it() {
    let db = test_support::open_db("pull-scan-predicate-corruption").await;
    scan_predicate_fixture(&db).await;
    db.inner_db()
        .put(
            keys::DataKey::Data {
                scope: keys::scope::DataScope::LegacyUnscoped,
                kind: keys::DataKeyKind::NodeProperty(keys::NodePropertyKey::new(4)),
            }
            .to_bytes(),
            Bytes::from_static(b"corrupt node row"),
        )
        .await
        .unwrap();
    let reads = node_scan_plan(helix_ast::expr::Predicate::eq("status", "active"));
    let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
    ctx.enable_request_read_view().await.unwrap();
    let mut source = Source::new(&ctx, Plan::Access(&reads)).unwrap();
    let first = source.next(&mut ctx).await.unwrap().unwrap();
    assert_eq!(
        ctx.stream_rows(first, "test").unwrap()[0].current,
        Some(ElementRef::Node(1))
    );
    let mut error = None;
    while error.is_none() {
        match source.next(&mut ctx).await {
            Ok(Some(_)) => {}
            Ok(None) => panic!("the corrupt row must fail the scan"),
            Err(failure) => error = Some(failure),
        }
    }
    assert!(matches!(
        error,
        Some(HelixDbError::Encoding(
            crate::encoding::error::EncodingError::Rkyv(_)
        ))
    ));
    let id_only = node_scan_plan(helix_ast::expr::Predicate::eq("$id", 4_i64));
    let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
    ctx.enable_request_read_view().await.unwrap();
    assert_eq!(scan_ids(&mut ctx, &id_only).await.unwrap(), vec![4]);
    db.close().await.unwrap();
}

#[tokio::test]
async fn read_only_predicate_scans_evaluate_the_scanned_record_without_reading_it_again() {
    let db = test_support::open_db("pull-scan-predicate-record-reuse").await;
    scan_predicate_fixture(&db).await;
    for (predicate, expected) in scan_predicate_cases() {
        let plan = node_scan_plan(predicate.clone());
        let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
        ctx.enable_request_read_view().await.unwrap();
        assert_eq!(scan_ids(&mut ctx, &plan).await.unwrap(), expected);
        let work = ctx.pull_work.snapshot();
        assert_eq!(work.raw_gets, 0, "{predicate:?}");
        assert_eq!(work.multi_get_keys, 0, "{predicate:?}");
    }
    db.close().await.unwrap();
}

/// In a write transaction a consumer can write a row the scan already
/// passed over; each predicate reads its row through the transaction.
#[tokio::test]
async fn write_transaction_scans_read_rows_written_after_the_scan_opened() {
    use crate::encoding::property::{encode_properties, Property};
    use crate::transaction::Mutation;
    let db = test_support::open_db("pull-scan-predicate-write-tx").await;
    scan_predicate_fixture(&db).await;
    let plan = node_scan_plan(helix_ast::expr::Predicate::eq("status", "active"));
    let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
    ctx.enable_request_write_scope().await.unwrap();
    let mut source = Source::new(&ctx, Plan::Access(&plan)).unwrap();
    let first = source.next(&mut ctx).await.unwrap().unwrap();
    assert_eq!(
        ctx.stream_rows(first, "test").unwrap()[0].current,
        Some(ElementRef::Node(1))
    );
    ctx.active_write_tx()
        .unwrap()
        .txn
        .put(
            keys::DataKey::Data {
                scope: keys::scope::DataScope::LegacyUnscoped,
                kind: keys::DataKeyKind::NodeProperty(keys::NodePropertyKey::new(3)),
            }
            .to_bytes(),
            encode_properties(&[Property::string("status", "inactive")]),
        )
        .unwrap();
    let mut rest = Vec::new();
    while let Some(value) = source.next(&mut ctx).await.unwrap() {
        rest.extend(
            ctx.stream_rows(value, "test")
                .unwrap()
                .into_iter()
                .map(|row| row.current.unwrap().id()),
        );
    }
    assert_eq!(rest, vec![6]);
    assert!(ctx.pull_work.snapshot().raw_gets > 0);
    ctx.abort_request_write_scope();
    db.close().await.unwrap();
}

/// A predicate scan charges every row its predicate reads to the
/// request's row-memory budget, as the storage read it once made did: a
/// row larger than the budget fails the scan only when read, and every
/// charge is released after it.
#[tokio::test]
async fn predicate_scans_charge_evaluated_rows_to_the_row_memory_budget() {
    let db = test_support::open_db("pull-scan-predicate-budget").await;
    scan_predicate_fixture(&db).await;
    let plan = node_scan_plan(helix_ast::expr::Predicate::eq("status", "active"));
    // Row 3 holds a 6 KiB embedding and row 7 a 4 KiB blob.
    let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
    ctx.enable_request_read_view().await.unwrap();
    ctx.row_memory = Some(crate::query_resources::Budget::new(2048));
    assert!(matches!(
        scan_ids(&mut ctx, &plan).await,
        Err(HelixDbError::QueryMemoryLimitExceeded)
    ));
    // A predicate that reads no record charges none, as before.
    let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
    ctx.enable_request_read_view().await.unwrap();
    ctx.row_memory = Some(crate::query_resources::Budget::new(2048));
    assert_eq!(
        scan_ids(
            &mut ctx,
            &node_scan_plan(helix_ast::expr::Predicate::eq("$id", 3_i64))
        )
        .await
        .unwrap(),
        vec![3]
    );
    let limit = 1 << 20;
    let budget = crate::query_resources::Budget::new(limit);
    let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
    ctx.enable_request_read_view().await.unwrap();
    ctx.row_memory = Some(budget.clone());
    assert_eq!(scan_ids(&mut ctx, &plan).await.unwrap(), vec![1, 3, 6]);
    assert!(
        budget.peak() >= 1536 * size_of::<f32>(),
        "{}",
        budget.peak()
    );
    assert_eq!(budget.available(), limit);
    db.close().await.unwrap();
}

/// Scan predicates that read scanned records instead of storage charge
/// the row-memory budget, fail on it and report reads exactly as their
/// storage reads did. Pull scans, direct and single-cursor stream counts,
/// and the row cursor compound counts consume are pinned, with and without
/// the request read cache, against figures measured on the storage-read
/// implementation: results, peak memory, reads, and the smallest budget
/// that succeeds.
#[tokio::test]
async fn scan_predicates_account_like_the_storage_reads_they_replace() {
    use crate::encoding::property::{encode_properties, Property};
    use helix_ast::expr::Predicate as P;
    #[derive(Clone, Copy, Debug)]
    enum Path {
        Pull,
        DirectCount,
        StreamCount,
        Cursor,
    }
    async fn count(ctx: &mut ExecutionContext<'_>, plan: &exec::ExecCountPlan) -> Result<Vec<u64>> {
        let read = ctx.execute_count(ExecutionValue::Stream(Vec::new()), plan);
        let ExecutionValue::Count(count) = read.await? else {
            panic!("a count plan returns a count");
        };
        Ok(vec![count as u64])
    }
    async fn run(
        db: &crate::HelixDB,
        path: Path,
        predicate: &P,
        limit: usize,
        cache: bool,
        passes: usize,
    ) -> (
        Result<Vec<u64>>,
        usize,
        crate::query_resources::StorageReadUsage,
    ) {
        let budget = crate::query_resources::Budget::new(limit);
        let mut ctx = ExecutionContext::new(db, context::ParamBindings::default());
        ctx.enable_request_read_view().await.unwrap();
        ctx.row_memory = Some(budget.clone());
        if cache {
            ctx.enable_request_read_cache(256 * 1024);
        }
        let plan = exec::ExecNodeAuthoritativeScanPredicate::Predicate(
            ir::PredicatePlan::new(predicate.clone()).unwrap(),
        );
        let mut result = Ok(Vec::new());
        // A second pass meets the first pass's cached reads.
        for _ in 0..passes {
            let pass = match path {
                Path::Pull => {
                    let access =
                        exec::ExecAccessPlan::Node(exec::ExecNodeAccessPlan::AuthoritativeScan {
                            predicate: plan.clone(),
                        });
                    scan_ids(&mut ctx, &access).await
                }
                Path::DirectCount => {
                    let plan =
                        exec::ExecCountPlan::NodeAuthoritativeScan(exec::ExecNodeScanCountPlan {
                            predicate: plan.clone(),
                            window: exec::ExecCountWindowPlan::identity(),
                        });
                    count(&mut ctx, &plan).await
                }
                Path::StreamCount => {
                    let plan = exec::ExecCountPlan::Stream(exec::ExecCountStreamPlan {
                        cursor: exec::ExecCountCursorPlan::NodeAuthoritativeScan(plan.clone()),
                        window: exec::ExecCountWindowPlan::identity(),
                    });
                    count(&mut ctx, &plan).await
                }
                Path::Cursor => {
                    let cursor = exec::ExecCountCursorPlan::NodeAuthoritativeScan(plan.clone());
                    ctx.count_cursor(&cursor, &mut None).await.map(|rows| {
                        rows.into_iter()
                            .map(|row| row.current.unwrap().id())
                            .collect()
                    })
                }
            };
            let failed = pass.is_err();
            result = pass;
            if failed {
                break;
            }
        }
        drop(ctx);
        assert_eq!(budget.available(), limit, "every charge is released");
        (result, budget.peak(), budget.reads())
    }

    let db = test_support::open_db("pull-scan-predicate-accounting").await;
    let rows = [
        vec![Property::string("status", "active")],
        vec![
            Property::string("status", "active"),
            Property::f32_array("embedding", vec![0.5; 1536]),
        ],
        vec![Property::string("status", "inactive")],
        Vec::new(),
        vec![Property::bytes("blob", vec![1; 4096])],
    ];
    for (id, properties) in (1_u64..).zip(&rows) {
        db.inner_db()
            .put(
                keys::DataKey::Data {
                    scope: keys::scope::DataScope::LegacyUnscoped,
                    kind: keys::DataKeyKind::NodeProperty(keys::NodePropertyKey::new(id)),
                }
                .to_bytes(),
                encode_properties(properties),
            )
            .await
            .unwrap();
    }
    let predicates = [
        (P::eq("status", "active"), vec![1, 2], true),
        (P::eq("$id", 3_i64), vec![3], false),
        (P::is_not_null("embedding"), vec![2], true),
    ];
    for path in [
        Path::Pull,
        Path::DirectCount,
        Path::StreamCount,
        Path::Cursor,
    ] {
        for (predicate, ids, reads_records) in &predicates {
            for cache in [false, true] {
                let expected_rows = match path {
                    Path::Pull | Path::Cursor => ids.clone(),
                    Path::DirectCount | Path::StreamCount => vec![ids.len() as u64],
                };
                // Figures measured on the storage-read implementation.
                // Only the pull scan and the row cursor report scanned
                // rows; the cursor holds every collected row at once.
                let scan_rows = match path {
                    Path::Pull | Path::Cursor => 10,
                    Path::DirectCount | Path::StreamCount => 0,
                };
                let (peak, min_budget) = match (path, reads_records, cache) {
                    (Path::Cursor, true, false) => (11_653, 11_653),
                    (Path::Cursor, true, true) => (24_546, 11_797),
                    (Path::Cursor, false, false) => (11_653, 11_653),
                    (Path::Cursor, false, true) => (11_797, 11_797),
                    (_, true, false) => (6_377, 6_377),
                    (_, true, true) => (17_182, 6_521),
                    (_, false, false) => (0, 0),
                    (_, false, true) => (144, 0),
                };
                // Each pass reads every scanned row a predicate needs; a
                // cached read of the first pass serves the second.
                let point_gets = match (reads_records, cache) {
                    (true, false) => 10,
                    (true, true) => 5,
                    (false, _) => 0,
                };
                let (result, actual_peak, reads) =
                    run(&db, path, predicate, 1 << 20, cache, 2).await;
                let case = format!("{path:?} {predicate:?} cache={cache}");
                assert_eq!(result.unwrap(), expected_rows, "{case}");
                assert_eq!(actual_peak, peak, "{case}");
                assert_eq!(
                    reads,
                    crate::query_resources::StorageReadUsage {
                        point_gets,
                        scans: 2,
                        scan_rows,
                        ..Default::default()
                    },
                    "{case}"
                );
                // The smallest budget that succeeds in one pass; one byte
                // less fails on the row budget.
                if min_budget > 0 {
                    let (result, _, _) = run(&db, path, predicate, min_budget - 1, cache, 1).await;
                    assert!(
                        matches!(result, Err(HelixDbError::QueryMemoryLimitExceeded)),
                        "{case}"
                    );
                }
                let (result, _, _) = run(&db, path, predicate, min_budget, cache, 1).await;
                assert_eq!(result.unwrap(), expected_rows, "{case}");
            }
        }
    }
    db.close().await.unwrap();
}
