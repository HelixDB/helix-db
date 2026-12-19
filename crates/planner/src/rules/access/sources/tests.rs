use super::*;
use helix_ast::index::RangeIndexDirection;

use crate::{catalog, ir, logical};

fn literal(value: i64) -> ir::IndexValue {
    ir::IndexValue::Literal(
        ir::SecondaryIndexLiteral::new(helix_ast::value::PropertyValue::from(value)).unwrap(),
    )
}

fn name(value: &str) -> ir::NonEmptyString {
    ir::NonEmptyString::new(value).unwrap()
}

fn ids(values: Vec<u64>) -> ir::ElementIds {
    ir::ElementIds::new(ir::AtLeast::<_, 1>::try_from_vec(values).unwrap()).unwrap()
}

fn node_source(plan: ir::NodeAccessPlan) -> ir::NodeAccessSourcePlan {
    ir::NodeAccessSourcePlan::new(plan).unwrap()
}

fn edge_source(plan: ir::EdgeAccessPlan) -> ir::EdgeAccessSourcePlan {
    ir::EdgeAccessSourcePlan::new(plan).unwrap()
}

fn literal_limit(value: usize) -> ir::SearchLimitPlan {
    ir::SearchLimitPlan::Literal(std::num::NonZeroUsize::new(value).unwrap())
}

fn dynamic_limit() -> ir::SearchLimitPlan {
    ir::SearchLimitPlan::Expr(
        ir::SearchLimitExprPlan::new(helix_ast::expr::Expr::param("k")).unwrap(),
    )
}

fn search_index(name_value: &str) -> ir::SearchIndexPlan {
    ir::SearchIndexPlan {
        index_id: name(name_value),
        tenant: ir::SearchTenantPlan::Unscoped,
    }
}

fn vector_query() -> ir::VectorQueryInputPlan {
    ir::VectorQueryInputPlan::new(helix_ast::value::PropertyInput::from(
        helix_ast::value::PropertyValue::F32Array(vec![0.5]),
    ))
    .unwrap()
}

fn text_query() -> ir::TextQueryInputPlan {
    ir::TextQueryInputPlan::new(helix_ast::value::PropertyInput::from(
        helix_ast::value::PropertyValue::from("great"),
    ))
    .unwrap()
}

#[test]
fn common_label_recurses_through_homogeneous_sets() {
    let user = name("User");
    let node = node_source(ir::NodeAccessPlan::Union(ir::AtLeast::<_, 2>::from_pair(
        node_source(ir::NodeAccessPlan::LabelScan {
            label: user.clone(),
        }),
        node_source(ir::NodeAccessPlan::EqualityIndex {
            index: catalog::NodeEqualityIndexMeta::try_new("user_email").unwrap(),
            key: catalog::ScopedPropertyKey::try_new("User", "email").unwrap(),
            value: literal(1),
        }),
    )));
    let node_path = logical::AccessPath::Node(logical::NodeAccessPath::new(node.clone()));

    assert_eq!(node_source_common_label(&node), Some(&user));
    assert_eq!(access_path_common_label(&node_path), Some(&user));

    let mixed = edge_source(ir::EdgeAccessPlan::Union(ir::AtLeast::<_, 2>::from_pair(
        edge_source(ir::EdgeAccessPlan::LabelScan {
            label: name("LIKES"),
        }),
        edge_source(ir::EdgeAccessPlan::LabelScan {
            label: name("KNOWS"),
        }),
    )));
    assert!(edge_source_common_label(&mixed).is_none());
}

#[test]
fn direct_label_helpers_cover_index_and_search_families() {
    let user = name("User");
    let likes = name("LIKES");

    for plan in [
        ir::NodeAccessPlan::RangeIndex {
            iteration: crate::ir::RangeScanIteration::Forward,
            index: catalog::NodeRangeIndexMeta::try_new("user_age").unwrap(),
            key: catalog::ScopedPropertyDirectionKey::try_new(
                "User",
                "age",
                RangeIndexDirection::Asc,
            )
            .unwrap(),
            range: ir::IndexRange::All,
        },
        ir::NodeAccessPlan::VectorSearch {
            key: catalog::NodeSearchIndexKey::try_new("User", "embedding").unwrap(),
            index: search_index("user_embedding"),
            query_vector: vector_query(),
            k: literal_limit(3),
        },
        ir::NodeAccessPlan::TextSearch {
            key: catalog::NodeSearchIndexKey::try_new("User", "bio").unwrap(),
            index: search_index("user_bio"),
            query_text: text_query(),
            k: literal_limit(3),
        },
    ] {
        assert_eq!(plan.direct_label(), Some(&user));
    }

    for plan in [
        ir::EdgeAccessPlan::EqualityIndex {
            index: catalog::EdgeEqualityIndexMeta::try_new("likes_weight").unwrap(),
            key: catalog::ScopedPropertyKey::try_new("LIKES", "weight").unwrap(),
            value: literal(1),
        },
        ir::EdgeAccessPlan::RangeIndex {
            iteration: crate::ir::RangeScanIteration::Forward,
            index: catalog::EdgeRangeIndexMeta::try_new("likes_created").unwrap(),
            key: catalog::ScopedPropertyDirectionKey::try_new(
                "LIKES",
                "created",
                RangeIndexDirection::Desc,
            )
            .unwrap(),
            range: ir::IndexRange::All,
        },
        ir::EdgeAccessPlan::VectorSearch {
            key: catalog::EdgeSearchIndexKey::try_new("LIKES", "embedding").unwrap(),
            index: search_index("likes_embedding"),
            query_vector: vector_query(),
            k: literal_limit(3),
        },
        ir::EdgeAccessPlan::TextSearch {
            key: catalog::EdgeSearchIndexKey::try_new("LIKES", "comment").unwrap(),
            index: search_index("likes_comment"),
            query_text: text_query(),
            k: literal_limit(3),
        },
    ] {
        assert_eq!(plan.direct_label(), Some(&likes));
    }

    assert!(ir::NodeAccessPlan::AllScan.direct_label().is_none());
    assert!(ir::EdgeAccessPlan::AllScan.direct_label().is_none());
}

#[test]
fn path_helpers_preserve_residual_free_boundaries() {
    let AccessPathFromPlan::Access(node_path) =
        node_access_path_from_plan(ir::NodeAccessPlan::Empty)
    else {
        panic!("empty node access should be residual-free");
    };
    assert!(access_path_is_direct_empty(&node_path));
    assert!(matches!(
        empty_access_path_like(&node_path),
        logical::AccessPath::Node(path)
            if matches!(path.source().as_ref(), ir::NodeAccessPlan::Empty)
    ));

    let source = node_source(ir::NodeAccessPlan::AllScan);
    let filtered = ir::NodeAccessPlan::ScanThenFilter {
        source,
        residual: ir::PredicatePlan::new(helix_ast::expr::Predicate::eq("active", true)).unwrap(),
    };
    assert_eq!(
        node_access_path_from_plan(filtered),
        AccessPathFromPlan::NotResidualFree
    );

    let AccessPathFromPlan::Access(edge_path) =
        edge_access_path_from_plan(ir::EdgeAccessPlan::Empty)
    else {
        panic!("empty edge access should be residual-free");
    };
    assert!(access_path_is_direct_empty(&edge_path));
    assert!(matches!(
        empty_access_path_like(&edge_path),
        logical::AccessPath::Edge(path)
            if matches!(path.source().as_ref(), ir::EdgeAccessPlan::Empty)
    ));
}

#[test]
fn hard_cardinality_bounds_cover_point_unique_search_and_sets() {
    let unique = node_source(ir::NodeAccessPlan::EqualityIndex {
        index: catalog::NodeEqualityIndexMeta::try_new("user_email")
            .unwrap()
            .with_uniqueness(catalog::IndexUniqueness::Unique),
        key: catalog::ScopedPropertyKey::try_new("User", "email").unwrap(),
        value: literal(1),
    });
    assert_eq!(node_source_hard_cardinality_upper_bound(&unique), Some(1));

    let point = edge_source(ir::EdgeAccessPlan::PointIds {
        ids: ids(vec![10, 20, 30]),
    });
    let search = edge_source(ir::EdgeAccessPlan::TextSearch {
        key: catalog::EdgeSearchIndexKey::try_new("LIKES", "comment").unwrap(),
        index: ir::SearchIndexPlan {
            index_id: name("likes_comment"),
            tenant: ir::SearchTenantPlan::Unscoped,
        },
        query_text: ir::TextQueryInputPlan::new(helix_ast::value::PropertyInput::from(
            helix_ast::value::PropertyValue::from("great"),
        ))
        .unwrap(),
        k: literal_limit(5),
    });
    let union = edge_source(ir::EdgeAccessPlan::Union(ir::AtLeast::<_, 2>::from_pair(
        point.clone(),
        search.clone(),
    )));
    let intersection = edge_source(ir::EdgeAccessPlan::Intersect(
        ir::AtLeast::<_, 2>::from_pair(point, search),
    ));

    assert_eq!(edge_source_hard_cardinality_upper_bound(&union), Some(8));
    assert_eq!(
        edge_source_hard_cardinality_upper_bound(&intersection),
        Some(3)
    );
    assert!(
        node_source_hard_cardinality_upper_bound(&node_source(ir::NodeAccessPlan::AllScan))
            .is_none()
    );

    let dynamic_search = node_source(ir::NodeAccessPlan::VectorSearch {
        key: catalog::NodeSearchIndexKey::try_new("User", "embedding").unwrap(),
        index: search_index("user_embedding"),
        query_vector: vector_query(),
        k: dynamic_limit(),
    });
    assert!(node_source_hard_cardinality_upper_bound(&dynamic_search).is_none());

    let unknown_union = node_source(ir::NodeAccessPlan::Union(ir::AtLeast::<_, 2>::from_pair(
        node_source(ir::NodeAccessPlan::PointIds { ids: ids(vec![1]) }),
        node_source(ir::NodeAccessPlan::AllScan),
    )));
    assert!(node_source_hard_cardinality_upper_bound(&unknown_union).is_none());
}

#[test]
fn dedupe_preserves_first_occurrence_order_and_reports_changes() {
    let first = node_source(ir::NodeAccessPlan::LabelScan {
        label: name("User"),
    });
    let duplicate = first.clone();
    let second = node_source(ir::NodeAccessPlan::LabelScan {
        label: name("Account"),
    });
    let mut plans = vec![first.clone(), second.clone(), duplicate];
    let mut changed = false;

    dedupe_node_sources(&mut plans, &mut changed);

    assert!(changed);
    assert_eq!(plans, vec![first, second]);

    changed = false;
    dedupe_node_sources(&mut plans, &mut changed);
    assert!(!changed);
}

#[test]
fn set_constructors_encode_empty_single_and_many_shapes() {
    assert!(matches!(
        node_union_from_sources(Vec::new()),
        ir::NodeAccessPlan::Empty
    ));
    assert!(matches!(
        node_intersection_from_sources(vec![node_source(ir::NodeAccessPlan::AllScan)]),
        ir::NodeAccessPlan::AllScan
    ));
    assert!(matches!(
        node_union_from_sources(vec![
            node_source(ir::NodeAccessPlan::LabelScan {
                label: name("User"),
            }),
            node_source(ir::NodeAccessPlan::LabelScan {
                label: name("Account"),
            }),
        ]),
        ir::NodeAccessPlan::Union(children) if children.as_ref().len() == 2
    ));
    assert!(matches!(
        edge_intersection_from_sources(vec![
            edge_source(ir::EdgeAccessPlan::LabelScan {
                label: name("LIKES"),
            }),
            edge_source(ir::EdgeAccessPlan::LabelScan {
                label: name("KNOWS"),
            }),
        ]),
        ir::EdgeAccessPlan::Intersect(children) if children.as_ref().len() == 2
    ));
    assert!(matches!(
        edge_union_from_sources(Vec::new()),
        ir::EdgeAccessPlan::Empty
    ));
    assert!(matches!(
        edge_union_from_sources(vec![edge_source(ir::EdgeAccessPlan::AllScan)]),
        ir::EdgeAccessPlan::AllScan
    ));
}

fn bound(value: helix_ast::value::PropertyValue, inclusive: bool) -> ir::IndexBound {
    let value = ir::RangeIndexValue::literal(value).unwrap();
    match inclusive {
        true => ir::IndexBound::Inclusive(value),
        false => ir::IndexBound::Exclusive(value),
    }
}

fn param_bound(name_value: &str) -> ir::IndexBound {
    ir::IndexBound::Inclusive(ir::RangeIndexValue::param(name_value).unwrap())
}

fn node_range(property: &str, range: ir::IndexRange) -> ir::NodeAccessSourcePlan {
    node_source(ir::NodeAccessPlan::RangeIndex {
        iteration: ir::RangeScanIteration::Forward,
        index: catalog::NodeRangeIndexMeta::try_new(format!("post_{property}")).unwrap(),
        key: catalog::ScopedPropertyDirectionKey::try_new(
            "Post",
            property,
            RangeIndexDirection::Asc,
        )
        .unwrap(),
        range,
    })
}

fn edge_range(property: &str, range: ir::IndexRange) -> ir::EdgeAccessSourcePlan {
    edge_source(ir::EdgeAccessPlan::RangeIndex {
        iteration: ir::RangeScanIteration::Forward,
        index: catalog::EdgeRangeIndexMeta::try_new(format!("follows_{property}")).unwrap(),
        key: catalog::ScopedPropertyDirectionKey::try_new(
            "FOLLOWS",
            property,
            RangeIndexDirection::Asc,
        )
        .unwrap(),
        range,
    })
}

fn lower(value: i64, inclusive: bool) -> ir::IndexRange {
    ir::IndexRange::Lower {
        lower: bound(helix_ast::value::PropertyValue::from(value), inclusive),
    }
}

fn upper(value: i64, inclusive: bool) -> ir::IndexRange {
    ir::IndexRange::Upper {
        upper: bound(helix_ast::value::PropertyValue::from(value), inclusive),
    }
}

fn between(lower: ir::IndexBound, upper: ir::IndexBound) -> ir::IndexRange {
    ir::IndexRange::Between(ir::IndexBetweenRange::new(lower, upper).unwrap())
}

fn int(value: i64, inclusive: bool) -> ir::IndexBound {
    bound(helix_ast::value::PropertyValue::from(value), inclusive)
}

#[test]
fn intersections_merge_complementary_same_key_bounds_into_one_range() {
    let created = |range| node_range("createdAt", range);
    // `gte a AND lt b` on one key is the one `[a, b)` range, in either order.
    for (left, right) in [
        (lower(10, true), upper(20, false)),
        (upper(20, false), lower(10, true)),
    ] {
        assert_eq!(
            node_intersection_from_sources(vec![created(left), created(right)]),
            created(between(int(10, true), int(20, false)))
                .as_ref()
                .clone()
        );
    }
    // Inclusive and exclusive bounds keep their own kind on each side, and
    // equal bounds are one point.
    assert_eq!(
        node_intersection_from_sources(vec![created(lower(10, false)), created(upper(20, true))]),
        created(between(int(10, false), int(20, true)))
            .as_ref()
            .clone()
    );
    assert_eq!(
        node_intersection_from_sources(vec![created(lower(5, true)), created(upper(5, true))]),
        created(between(int(5, true), int(5, true)))
            .as_ref()
            .clone()
    );
    // A redundant bound keeps the tighter one, exclusive at a tie.
    assert_eq!(
        node_intersection_from_sources(vec![
            created(lower(0, true)),
            created(lower(50, true)),
            created(lower(50, false)),
        ]),
        created(lower(50, false)).as_ref().clone()
    );
    // Mixed numeric literals compare exactly.
    let float =
        |value: f64, inclusive| bound(helix_ast::value::PropertyValue::F64(value), inclusive);
    assert_eq!(
        node_intersection_from_sources(vec![
            created(lower(5, true)),
            created(ir::IndexRange::Upper {
                upper: float(10.5, false),
            }),
        ]),
        created(between(int(5, true), float(10.5, false)))
            .as_ref()
            .clone()
    );
    // Dynamic bounds on opposite sides merge as well.
    assert_eq!(
        node_intersection_from_sources(vec![
            created(ir::IndexRange::Lower {
                lower: param_bound("from"),
            }),
            created(ir::IndexRange::Upper {
                upper: param_bound("to"),
            }),
        ]),
        created(between(param_bound("from"), param_bound("to")))
            .as_ref()
            .clone()
    );
}

#[test]
fn intersections_keep_ranges_whose_bounds_cannot_be_combined() {
    let created = |range| node_range("createdAt", range);
    // Two dynamic lower bounds: the tighter is unknown until runtime.
    let dynamic = vec![
        created(ir::IndexRange::Lower {
            lower: param_bound("a"),
        }),
        created(ir::IndexRange::Lower {
            lower: param_bound("b"),
        }),
    ];
    assert_eq!(
        node_intersection_from_sources(dynamic.clone()),
        ir::NodeAccessPlan::Intersect(ir::AtLeast::<_, 2>::try_from_vec(dynamic).unwrap())
    );
    // Literal bounds no value satisfies at once, inverted or of
    // incomparable types, read nothing, however the steps added them.
    for contradiction in [
        vec![created(lower(5, false)), created(upper(3, false))],
        vec![
            created(lower(5, true)),
            created(ir::IndexRange::Upper {
                upper: bound(helix_ast::value::PropertyValue::from("x"), false),
            }),
        ],
        vec![
            created(between(int(1, true), int(9, true))),
            node_range("score", lower(3, true)),
            created(lower(10, true)),
        ],
    ] {
        assert_eq!(
            node_intersection_from_sources(contradiction),
            ir::NodeAccessPlan::Empty
        );
    }
    // Different keys never merge.
    let other_key = vec![created(lower(5, true)), node_range("score", upper(9, true))];
    assert_eq!(
        node_intersection_from_sources(other_key.clone()),
        ir::NodeAccessPlan::Intersect(ir::AtLeast::<_, 2>::try_from_vec(other_key).unwrap())
    );
}

#[test]
fn merged_ranges_keep_the_reverse_scan_an_ordering_chose() {
    let reverse = |range| {
        node_source(ir::NodeAccessPlan::RangeIndex {
            iteration: ir::RangeScanIteration::Reverse,
            index: catalog::NodeRangeIndexMeta::try_new("post_createdAt").unwrap(),
            key: catalog::ScopedPropertyDirectionKey::try_new(
                "Post",
                "createdAt",
                RangeIndexDirection::Asc,
            )
            .unwrap(),
            range,
        })
    };
    let created = |range| node_range("createdAt", range);
    for sources in [
        vec![reverse(lower(5, true)), created(upper(9, true))],
        vec![created(upper(9, true)), reverse(lower(5, true))],
    ] {
        assert_eq!(
            node_intersection_from_sources(sources),
            reverse(between(int(5, true), int(9, true)))
                .as_ref()
                .clone()
        );
    }
    let since = |iteration, range| {
        edge_source(ir::EdgeAccessPlan::RangeIndex {
            iteration,
            index: catalog::EdgeRangeIndexMeta::try_new("follows_since").unwrap(),
            key: catalog::ScopedPropertyDirectionKey::try_new(
                "FOLLOWS",
                "since",
                RangeIndexDirection::Asc,
            )
            .unwrap(),
            range,
        })
    };
    assert_eq!(
        edge_intersection_from_sources(vec![
            since(ir::RangeScanIteration::Forward, lower(5, true)),
            since(ir::RangeScanIteration::Reverse, upper(9, true)),
        ]),
        since(
            ir::RangeScanIteration::Reverse,
            between(int(5, true), int(9, true))
        )
        .as_ref()
        .clone()
    );
}

#[test]
fn intersections_flatten_nested_sets_and_merge_at_the_first_range() {
    let created = |range| node_range("createdAt", range);
    let status = node_source(ir::NodeAccessPlan::EqualityIndex {
        index: catalog::NodeEqualityIndexMeta::try_new("post_status").unwrap(),
        key: catalog::ScopedPropertyKey::try_new("Post", "status").unwrap(),
        value: literal(1),
    });
    let score = node_range("score", lower(3, true));
    // A later `where` adds a bound to an intersection built earlier.
    let earlier = node_source(ir::NodeAccessPlan::Intersect(
        ir::AtLeast::<_, 2>::from_pair(created(lower(10, true)), status.clone()),
    ));
    assert_eq!(
        node_intersection_from_sources(vec![earlier, score.clone(), created(upper(20, false))]),
        ir::NodeAccessPlan::Intersect(
            ir::AtLeast::<_, 2>::try_from_vec(vec![
                created(between(int(10, true), int(20, false))),
                status,
                score,
            ])
            .unwrap()
        )
    );
}

#[test]
fn edge_intersections_merge_same_key_bounds() {
    let since = |range| edge_range("since", range);
    assert_eq!(
        edge_intersection_from_sources(vec![since(lower(10, true)), since(upper(20, false))]),
        since(between(int(10, true), int(20, false)))
            .as_ref()
            .clone()
    );
    let nested = edge_source(ir::EdgeAccessPlan::Intersect(
        ir::AtLeast::<_, 2>::from_pair(
            since(lower(10, true)),
            edge_range("weight", lower(1, true)),
        ),
    ));
    assert_eq!(
        edge_intersection_from_sources(vec![nested, since(upper(20, false))]),
        ir::EdgeAccessPlan::Intersect(ir::AtLeast::<_, 2>::from_pair(
            since(between(int(10, true), int(20, false))),
            edge_range("weight", lower(1, true)),
        ))
    );
    let dynamic = vec![
        since(ir::IndexRange::Upper {
            upper: param_bound("a"),
        }),
        since(ir::IndexRange::Upper {
            upper: param_bound("b"),
        }),
    ];
    assert_eq!(
        edge_intersection_from_sources(dynamic.clone()),
        ir::EdgeAccessPlan::Intersect(ir::AtLeast::<_, 2>::try_from_vec(dynamic).unwrap())
    );
}

#[test]
fn intersections_drive_from_the_narrowest_range() {
    let created = |range| node_range("createdAt", range);
    let score = |range| node_range("score", range);
    let status = node_source(ir::NodeAccessPlan::EqualityIndex {
        index: catalog::NodeEqualityIndexMeta::try_new("post_status").unwrap(),
        key: catalog::ScopedPropertyKey::try_new("Post", "status").unwrap(),
        value: literal(1),
    });
    let window = || between(int(10, true), int(20, false));
    let point = || between(int(7, true), int(7, true));
    for (sources, expected) in [
        // The narrowest range takes the first range's place; the other
        // sources keep their order.
        (
            vec![score(lower(3, true)), status.clone(), created(window())],
            vec![created(window()), score(lower(3, true)), status.clone()],
        ),
        (
            vec![status.clone(), score(lower(3, true)), created(point())],
            vec![status.clone(), created(point()), score(lower(3, true))],
        ),
        // A point is narrower than a bounded range, which is narrower than
        // a half-open one, which is narrower than an unbounded one.
        (
            vec![score(window()), created(point())],
            vec![created(point()), score(window())],
        ),
        (
            vec![score(ir::IndexRange::All), created(upper(3, true))],
            vec![created(upper(3, true)), score(ir::IndexRange::All)],
        ),
        // Equal widths keep the written order. A bounded parameter range is
        // never a point: its bounds are unknown until runtime.
        (
            vec![score(lower(3, true)), created(upper(3, true))],
            vec![score(lower(3, true)), created(upper(3, true))],
        ),
        (
            vec![
                score(window()),
                created(between(param_bound("a"), param_bound("a"))),
            ],
            vec![
                score(window()),
                created(between(param_bound("a"), param_bound("a"))),
            ],
        ),
    ] {
        assert_eq!(
            node_predicate_intersection_from_sources(sources),
            ir::NodeAccessPlan::Intersect(ir::AtLeast::<_, 2>::try_from_vec(expected).unwrap())
        );
    }
    // Set rules rebuild through the plain constructor, which keeps the order
    // it is given, and a reverse range an ordering chose keeps its place.
    let written = vec![score(lower(3, true)), created(window())];
    assert_eq!(
        node_intersection_from_sources(written.clone()),
        ir::NodeAccessPlan::Intersect(ir::AtLeast::<_, 2>::try_from_vec(written).unwrap())
    );
    let ordered = vec![
        node_source(ir::NodeAccessPlan::RangeIndex {
            iteration: ir::RangeScanIteration::Reverse,
            index: catalog::NodeRangeIndexMeta::try_new("post_score").unwrap(),
            key: catalog::ScopedPropertyDirectionKey::try_new(
                "Post",
                "score",
                RangeIndexDirection::Asc,
            )
            .unwrap(),
            range: lower(3, true),
        }),
        created(point()),
    ];
    assert_eq!(
        node_predicate_intersection_from_sources(ordered.clone()),
        ir::NodeAccessPlan::Intersect(ir::AtLeast::<_, 2>::try_from_vec(ordered).unwrap())
    );
    let since = |range| edge_range("since", range);
    let weight = |range| edge_range("weight", range);
    assert_eq!(
        edge_predicate_intersection_from_sources(vec![since(lower(0, true)), weight(window())]),
        ir::EdgeAccessPlan::Intersect(ir::AtLeast::<_, 2>::from_pair(
            weight(window()),
            since(lower(0, true)),
        ))
    );
}
