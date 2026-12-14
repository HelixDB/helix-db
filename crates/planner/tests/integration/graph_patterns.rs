use helix_planner::{
    context, cost, logical, optimizer, physical, properties, relational as r, rules,
};
use std::collections::BTreeSet;

#[test]
fn cascades_chooses_less_expansion_work_over_the_smallest_start() {
    let storage = cost::StorageCostProfile::default();
    let pattern = r::GraphPatternOrder::new(
        vec![
            r::PatternSource {
                slot: r::Slot(0),
                rows: 1,
                access_cost: storage.range_scan(cost::EstimatedRows::rows(1)),
            },
            r::PatternSource {
                slot: r::Slot(1),
                rows: 10,
                access_cost: storage.range_scan(cost::EstimatedRows::rows(10)),
            },
        ],
        vec![r::PatternExpansion {
            from: r::Slot(0),
            to: r::Slot(1),
            relationship: r::Slot(2),
            forward_rows: 10000,
            reverse_rows: 1,
            scan: None,
        }],
        BTreeSet::new(),
    )
    .unwrap();
    let seed = pattern.schedule(&storage);
    assert_eq!(seed.steps[0], r::MatchStep::Scan(r::Slot(0)));
    let config =
        optimizer::OptimizerConfig::from_context(&context::PlannerContext::default()).into_owned();
    let rules = rules::SeedRuleSet::default();
    let result = rules
        .optimizer()
        .optimize(logical::LogicalExpr::GraphPattern(pattern), &config)
        .unwrap();
    let selected = result.best_alternative(result.roots()[0]).unwrap();
    let physical::PhysicalExpr::GraphPattern(order) = &selected.expr else {
        panic!("pattern alternative");
    };
    let best = order.schedule(&storage);
    assert_eq!(best.steps[0], r::MatchStep::Scan(r::Slot(1)));
    assert!(best.cost.range_nexts < seed.cost.range_nexts);
    assert_eq!(best.estimated_rows, 10);
    assert!(!result.metrics().guardrail_hit);
    assert_eq!(result.metrics().memo_groups, 1);
}

#[test]
fn expansion_priorities_are_explored_and_bound_endpoints_stay_correlated() {
    let sources = (0..3)
        .map(|i| r::PatternSource {
            slot: r::Slot(i),
            rows: 1,
            access_cost: cost::CostVector::ZERO,
        })
        .collect();
    let relationships = vec![
        r::PatternExpansion {
            from: r::Slot(0),
            to: r::Slot(1),
            relationship: r::Slot(3),
            forward_rows: 1000,
            reverse_rows: 1000,
            scan: None,
        },
        r::PatternExpansion {
            from: r::Slot(0),
            to: r::Slot(2),
            relationship: r::Slot(4),
            forward_rows: 0,
            reverse_rows: 0,
            scan: None,
        },
    ];
    let pattern = r::GraphPatternOrder::new(
        sources,
        relationships,
        BTreeSet::from([r::Slot(0), r::Slot(2)]),
    )
    .unwrap();
    let rules = rules::SeedRuleSet::default();
    let mut context = context::PlannerContext::default();
    context.optimizer_limits.rule_fires = properties::PositiveUsize::at_least_one(4);
    let result = rules
        .optimizer()
        .optimize(
            logical::LogicalExpr::GraphPattern(pattern),
            &optimizer::OptimizerConfig::from_context(&context),
        )
        .unwrap();
    assert!(result.metrics().rule_fires <= 4);
    let alternative = result.best_alternative(result.roots()[0]).unwrap();
    let physical::PhysicalExpr::GraphPattern(order) = &alternative.expr else {
        panic!("pattern alternative");
    };
    let schedule = order.schedule(&context.storage);
    assert!(schedule
        .steps
        .iter()
        .all(|step| !matches!(step, r::MatchStep::Scan(_))));
    assert_eq!(schedule.steps.len(), 2);
    assert_eq!(schedule.cartesian_products, 0);
}

#[test]
fn graph_pattern_contract_validates_deserialization_and_saturates_costs() {
    let source = r::PatternSource {
        slot: r::Slot(0),
        rows: u64::MAX,
        access_cost: cost::CostVector::ZERO,
    };
    assert!(r::GraphPatternOrder::new(vec![], vec![], BTreeSet::new()).is_err());
    assert!(r::GraphPatternOrder::new(
        vec![source.clone(), source.clone()],
        vec![],
        BTreeSet::new()
    )
    .is_err());
    let relationship = r::PatternExpansion {
        from: r::Slot(0),
        to: r::Slot(1),
        relationship: r::Slot(2),
        forward_rows: u64::MAX,
        reverse_rows: u64::MAX,
        scan: None,
    };
    assert!(r::GraphPatternOrder::new(
        vec![source.clone()],
        vec![relationship.clone()],
        BTreeSet::new()
    )
    .is_err());
    let pattern = r::GraphPatternOrder::new(
        vec![
            source,
            r::PatternSource {
                slot: r::Slot(1),
                rows: u64::MAX,
                access_cost: cost::CostVector::ZERO,
            },
        ],
        vec![relationship],
        BTreeSet::new(),
    )
    .unwrap();
    let value = serde_json::to_value(&pattern).unwrap();
    assert_eq!(
        serde_json::from_value::<r::GraphPatternOrder>(value.clone()).unwrap(),
        pattern
    );
    let mut invalid = value;
    invalid["source_priority"] = serde_json::json!([0, 0]);
    assert!(serde_json::from_value::<r::GraphPatternOrder>(invalid).is_err());
    let schedule = pattern.schedule(&cost::StorageCostProfile::default());
    assert_eq!(schedule.estimated_rows, u64::MAX);
    assert_eq!(schedule.cost.range_nexts, u64::MAX);
}

#[test]
fn relationship_scans_replace_full_scans_of_unbound_endpoints() {
    let storage = cost::StorageCostProfile::default();
    let rows = cost::EstimatedRows::rows(1000);
    let sources = || {
        (0..2)
            .map(|slot| r::PatternSource {
                slot: r::Slot(slot),
                rows: 1000,
                access_cost: storage.element_scan(rows),
            })
            .collect::<Vec<_>>()
    };
    let relationship = |scan| r::PatternExpansion {
        from: r::Slot(0),
        to: r::Slot(1),
        relationship: r::Slot(2),
        forward_rows: 1,
        reverse_rows: 1,
        scan,
    };
    let expand = r::GraphPatternOrder::new(sources(), vec![relationship(None)], BTreeSet::new())
        .unwrap()
        .schedule(&storage);
    assert_eq!(expand.steps[0], r::MatchStep::Scan(r::Slot(0)));
    let order = r::GraphPatternOrder::new(
        sources(),
        vec![relationship(Some(r::RelationshipScan {
            edges: 1000,
            undirected: false,
        }))],
        BTreeSet::new(),
    )
    .unwrap();
    let scan = order.schedule(&storage);
    assert_eq!(
        scan.steps,
        [r::MatchStep::ScanRelationship { relationship: 0 }]
    );
    assert_eq!(scan.estimated_rows, 1000);
    assert_eq!(scan.cartesian_products, 0);
    // One bitmap read and an endpoint read per edge, not a seek per node.
    assert!(scan.cost.range_seeks < expand.cost.range_seeks);
    assert!(scan.cost.latency < expand.cost.latency);
    // An absent scan is not serialized, so existing plan digests are stable.
    assert!(serde_json::to_value(relationship(None))
        .unwrap()
        .get("scan")
        .is_none());
    let value = serde_json::to_value(&order).unwrap();
    assert_eq!(
        serde_json::from_value::<r::GraphPatternOrder>(value.clone()).unwrap(),
        order
    );
    // A scan binds all three slots, so none of them may arrive bound.
    for slot in 0..3 {
        assert!(r::GraphPatternOrder::new(
            sources(),
            vec![relationship(Some(r::RelationshipScan {
                edges: 1,
                undirected: true
            }))],
            BTreeSet::from([r::Slot(slot)])
        )
        .is_err());
        let mut bound = value.clone();
        bound["incoming"] = serde_json::json!([slot]);
        assert!(serde_json::from_value::<r::GraphPatternOrder>(bound).is_err());
    }
}

#[test]
fn correlated_lookup_contracts_and_scan_alternatives_share_the_memo() {
    use helix_planner::catalog;
    let storage = cost::StorageCostProfile::default();
    let source = r::PatternSource {
        slot: r::Slot(0),
        rows: 10_000,
        access_cost: storage.range_scan(cost::EstimatedRows::rows(10_000)),
    };
    let pattern =
        r::GraphPatternOrder::new(vec![source], vec![], BTreeSet::from([r::Slot(1)])).unwrap();
    let lookup = r::PatternLookup {
        slot: r::Slot(0),
        probe: r::Slot(1),
        probe_property: None,
        matches: r::LookupMatch::Value,
        index: catalog::NodeEqualityIndexMeta::try_new("n-key").unwrap(),
        key: catalog::ScopedPropertyKey::try_new("N", "key").unwrap(),
        estimated_rows: 1,
    };
    for (target, probe) in [(1, 1), (0, 0), (2, 1), (0, 2)] {
        let invalid = r::PatternLookup {
            slot: r::Slot(target),
            probe: r::Slot(probe),
            ..lookup.clone()
        };
        assert!(pattern.clone().with_lookups(vec![invalid]).is_err());
    }
    assert!(pattern
        .clone()
        .with_lookups(vec![lookup.clone(), lookup.clone()])
        .is_err());
    for uniqueness in [
        catalog::IndexUniqueness::Unique,
        catalog::IndexUniqueness::NonUnique,
    ] {
        let lookup = r::PatternLookup {
            index: lookup.index.clone().with_uniqueness(uniqueness),
            ..lookup.clone()
        };
        let indexed = pattern.clone().with_lookups(vec![lookup.clone()]).unwrap();
        let encoded = serde_json::to_value(&indexed).unwrap();
        assert_eq!(
            serde_json::from_value::<r::GraphPatternOrder>(encoded.clone()).unwrap(),
            indexed
        );
        let mut invalid = encoded;
        invalid["lookups"][0]["probe"] = serde_json::json!(99);
        assert!(serde_json::from_value::<r::GraphPatternOrder>(invalid).is_err());
        let rules = rules::SeedRuleSet::default();
        let config = optimizer::OptimizerConfig::from_context(&context::PlannerContext::default())
            .into_owned();
        let result = rules
            .optimizer()
            .optimize(logical::LogicalExpr::GraphPattern(indexed), &config)
            .unwrap();
        let physical::PhysicalExpr::GraphPattern(selected) =
            &result.best_alternative(result.roots()[0]).unwrap().expr
        else {
            panic!("graph plan")
        };
        let schedule = selected.schedule(&storage);
        assert_eq!(schedule.steps, vec![r::MatchStep::IndexLookup(lookup)]);
        assert_eq!(schedule.estimated_rows, 1);
        assert_eq!(schedule.cartesian_products, 0);
        assert_eq!(result.metrics().memo_groups, 1);
        assert!(!result.metrics().guardrail_hit);
    }
}

proptest::proptest! {
    #[test]
    fn randomized_graph_plans_keep_every_edge_and_bound_memo_work(
        endpoints in proptest::collection::vec((0_usize..8,0_usize..8),0..16),
        incoming in proptest::collection::btree_set(0_u32..8,0..8),
        scannable in proptest::collection::vec(proptest::bool::ANY,16),
        budget in 1_usize..16,
    ) {
        let incoming=incoming.into_iter().map(r::Slot).collect::<std::collections::BTreeSet<_>>();
        let pattern=r::GraphPatternOrder::new(
            (0..8).map(|slot|r::PatternSource { slot:r::Slot(slot),rows:1_u64<<slot,access_cost:cost::CostVector::ZERO }).collect(),
            endpoints.iter().enumerate().map(|(i,(from,to))|r::PatternExpansion {
                from:r::Slot(*from as u32),to:r::Slot(*to as u32),relationship:r::Slot(8+i as u32),forward_rows:2,reverse_rows:3,
                scan:(scannable[i] && !incoming.contains(&r::Slot(*from as u32)) && !incoming.contains(&r::Slot(*to as u32))).then_some(r::RelationshipScan { edges:4, undirected:i%2==0 }),
            }).collect(),incoming.clone(),
        ).unwrap();
        let mut ctx=context::PlannerContext::default();
        ctx.optimizer_limits.rule_fires=properties::PositiveUsize::at_least_one(budget);
        let seed=rules::SeedRuleSet::default();
        let result=seed.optimizer().optimize(logical::LogicalExpr::GraphPattern(pattern.clone()),&optimizer::OptimizerConfig::from_context(&ctx)).unwrap();
        proptest::prop_assert!(result.metrics().rule_fires<=budget);
        let order=match result.best_alternative(result.roots()[0]) {
            Ok(alternative)=>match &alternative.expr {physical::PhysicalExpr::GraphPattern(order)=>order, _=>unreachable!()},
            Err(_)=>{proptest::prop_assert!(result.metrics().guardrail_hit);&pattern}
        };
        let schedule=order.schedule(&ctx.storage);
        let edges=schedule.steps.iter().filter_map(|step|match step {r::MatchStep::Expand{relationship,..}|r::MatchStep::ScanRelationship{relationship}=>Some(*relationship), _=>None}).collect::<std::collections::BTreeSet<_>>();
        proptest::prop_assert_eq!(edges.len(),endpoints.len());
        proptest::prop_assert!(schedule.steps.len()<=8+endpoints.len());
        // Expansions start from a bound endpoint; scans bind three unbound slots.
        let mut known=incoming;
        for step in &schedule.steps {
            match step {
                r::MatchStep::Expand{from,to,relationship,..}=>{
                    proptest::prop_assert!(known.contains(from));
                    known.extend([*to,r::Slot(8+*relationship as u32)]);
                }
                r::MatchStep::ScanRelationship{relationship}=>{
                    proptest::prop_assert!(scannable[*relationship]);
                    let (from,to)=endpoints[*relationship];
                    let slots=[r::Slot(from as u32),r::Slot(to as u32),r::Slot(8+*relationship as u32)];
                    proptest::prop_assert!(slots.iter().all(|slot|!known.contains(slot)));
                    known.extend(slots);
                }
                r::MatchStep::Scan(slot)=>{
                    proptest::prop_assert!(!known.contains(slot));
                    known.insert(*slot);
                }
                r::MatchStep::IndexLookup(_)|r::MatchStep::HashJoin{..}=>unreachable!("no lookups or joins"),
            }
        }
    }
}
