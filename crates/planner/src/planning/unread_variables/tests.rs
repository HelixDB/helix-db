use std::borrow::Cow;

use helix_ast::batch::{read_batch, write_batch, BatchCondition, ReadBatch, WriteBatch};
use helix_ast::expr::Predicate;
use helix_ast::graph::{EdgeRef, NodeRef};
use helix_ast::index::IndexSpec;
use helix_ast::traversal::{g, sub, Order, RepeatConfig};

use super::*;

fn rewritten(batch: &ReadBatch) -> Vec<BatchEntry> {
    streaming_entries(
        batch.entries(),
        batch.returns(),
        &context::PlannerLimits::default(),
        &context::Unstoppable,
    )
    .unwrap()
    .into_owned()
}

fn assert_rewrites_to(batch: ReadBatch, expected: ReadBatch) {
    assert_eq!(rewritten(&batch), expected.entries(), "{batch:#?}");
}

fn assert_unchanged(batch: &ReadBatch) {
    assert!(
        matches!(
            streaming_entries(
                batch.entries(),
                batch.returns(),
                &context::PlannerLimits::default(),
                &context::Unstoppable
            ),
            Ok(Cow::Borrowed(_))
        ),
        "{batch:#?}"
    );
}

fn assert_write_unchanged(batch: &WriteBatch) {
    assert!(
        matches!(
            streaming_entries(
                &batch.entries,
                &batch.returns,
                &context::PlannerLimits::default(),
                &context::Unstoppable
            ),
            Ok(Cow::Borrowed(_))
        ),
        "{batch:#?}"
    );
}

fn users() -> helix_ast::traversal::Traversal {
    g().n_with_label("User")
}

#[test]
fn unread_captures_are_removed_wherever_they_are() {
    assert_rewrites_to(
        read_batch()
            .var_as(
                "r",
                users().as_("u").out(Some("FOLLOWS")).limit(10_usize).id(),
            )
            .returning(["r"]),
        read_batch()
            .var_as("r", users().out(Some("FOLLOWS")).limit(10_usize).id())
            .returning(["r"]),
    );
    // Stacked captures, a store after a filter, and a capture at the root.
    assert_rewrites_to(
        read_batch()
            .var_as(
                "r",
                users()
                    .as_("a")
                    .store("b")
                    .where_(Predicate::eq("x", 1))
                    .store("c"),
            )
            .returning(["r"]),
        read_batch()
            .var_as("r", users().where_(Predicate::eq("x", 1)))
            .returning(["r"]),
    );
    // Inside branch bodies and for-each bodies.
    assert_rewrites_to(
        read_batch()
            .for_each_param(
                "items",
                read_batch().var_as(
                    "r",
                    users()
                        .union(vec![sub().out(Some("A")).as_("a"), sub().as_("b")])
                        .id(),
                ),
            )
            .returning(Vec::<String>::new()),
        read_batch()
            .for_each_param(
                "items",
                read_batch().var_as("r", users().union(vec![sub().out(Some("A")), sub()]).id()),
            )
            .returning(Vec::<String>::new()),
    );
}

#[test]
fn every_kind_of_read_keeps_a_capture() {
    let captured = || users().as_("u").limit(10_usize);
    for batch in [
        read_batch()
            .var_as("r", captured().select("u").count())
            .returning(["r"]),
        read_batch()
            .var_as("r", captured().within("u").count())
            .returning(["r"]),
        read_batch()
            .var_as("r", captured().without("u").count())
            .returning(["r"]),
        read_batch()
            .var_as("r", captured().inject("u").count())
            .returning(["r"]),
        read_batch()
            .var_as("r", captured().count())
            .returning(["r", "u"]),
        read_batch()
            .var_as("r", captured().count())
            .var_as("s", g().n(NodeRef::var("u")).count())
            .returning(["s"]),
        read_batch()
            .var_as("r", captured().count())
            .var_as("s", g().e(EdgeRef::var("u")).count())
            .returning(["s"]),
        read_batch()
            .var_as("r", captured().count())
            .var_as_if(
                "s",
                BatchCondition::VarNotEmpty("u".into()),
                users().count(),
            )
            .returning(["s"]),
        read_batch()
            .var_as("r", captured().count())
            .var_as("s", g().shortest_path(1_u64, NodeRef::var("u"), 3))
            .returning(["s"]),
        // A read in an earlier entry or a for-each body still counts: the
        // map is shared by every entry and every iteration.
        read_batch()
            .for_each_param(
                "items",
                read_batch()
                    .var_as("s", g().n(NodeRef::var("u")).count())
                    .var_as("r", captured().count()),
            )
            .returning(Vec::<String>::new()),
    ] {
        assert!(
            rewritten(&batch).iter().any(|entry| {
                let BatchEntry::Query(query) = entry else {
                    return matches!(entry, BatchEntry::ForEach { body, .. }
                        if format!("{body:?}").contains("As {"));
                };
                format!("{:?}", query.root).contains("As {")
            }),
            "{batch:#?}"
        );
    }
}

#[test]
fn write_batches_keep_mutation_target_reads() {
    for batch in [
        write_batch()
            .var_as("a", users().as_("u").limit(1_usize))
            .var_as(
                "e",
                users().add_e("KNOWS", NodeRef::var("u"), vec![("since", 1_i64)]),
            )
            .returning(Vec::<String>::new()),
        write_batch()
            .var_as("a", users().as_("u").limit(1_usize))
            .var_as("e", users().drop_edge(NodeRef::var("u")))
            .returning(Vec::<String>::new()),
        write_batch()
            .var_as("a", g().e_with_label("KNOWS").as_("k"))
            .var_as("e", g().drop_edge_by_id(EdgeRef::var("k")))
            .returning(Vec::<String>::new()),
    ] {
        assert_write_unchanged(&batch);
    }
}

#[test]
fn empty_names_are_left_for_lowering_to_reject() {
    assert_unchanged(
        &read_batch()
            .var_as("r", users().as_("").count())
            .returning(["r"]),
    );
    assert_unchanged(
        &read_batch()
            .var_as("", users())
            .var_as("r", g().n(NodeRef::var("")).count())
            .returning(["r"]),
    );
}

#[test]
fn index_build_lookup_uses_literal_names_and_survives_capture_removal() {
    let lookup = || g().get_index_build(IndexSpec::node_equality("User", "email"));
    assert_rewrites_to(
        read_batch()
            .var_as("total", users().as_("email").count())
            .var_as("build", lookup())
            .returning(["total", "build"]),
        read_batch()
            .var_as("total", users().count())
            .var_as("build", lookup())
            .returning(["total", "build"]),
    );
}

#[test]
fn batches_without_unread_captures_or_inlinable_variables_are_not_copied() {
    assert_unchanged(
        &read_batch()
            .var_as("r", users().limit(1_usize))
            .returning(["r"]),
    );
    assert_unchanged(&read_batch().returning(Vec::<String>::new()));
    // A returned variable is materialized because the response needs it.
    assert_unchanged(
        &read_batch()
            .var_as("users", users())
            .var_as("total", g().n(NodeRef::var("users")).count())
            .returning(["users", "total"]),
    );
}

#[test]
fn a_variable_read_only_as_later_sources_is_inlined() {
    // The audited "total plus first page" shape: both consumers are bounded.
    assert_rewrites_to(
        read_batch()
            .var_as("users", users())
            .var_as("total", g().n(NodeRef::var("users")).count())
            .var_as("page", g().n(NodeRef::var("users")).limit(10_usize).id())
            .returning(["total", "page"]),
        read_batch()
            .var_as("total", users().count())
            .var_as("page", users().limit(10_usize).id())
            .returning(["total", "page"]),
    );
    // A probe neither reads the whole source nor depends on its order.
    assert_rewrites_to(
        read_batch()
            .var_as("users", users())
            .var_as("total", g().n(NodeRef::var("users")).count())
            .var_as(
                "page",
                g().n(NodeRef::var("users")).dedup().limit(10_usize).id(),
            )
            .var_as("any", g().n(NodeRef::var("users")).exists())
            .returning(["total", "page", "any"]),
        read_batch()
            .var_as("total", users().count())
            .var_as("page", users().dedup().limit(10_usize).id())
            .var_as("any", users().exists())
            .returning(["total", "page", "any"]),
    );
    // One consumer, however unbounded, reads the source once either way.
    let ordered = || {
        g().n_with_label_where("User", Predicate::eq("tenant", "a"))
            .order_by("created_at", Order::Desc)
    };
    assert_rewrites_to(
        read_batch()
            .var_as("tenant", ordered())
            .var_as("r", g().n(NodeRef::var("tenant")).values(vec!["name"]))
            .returning(["r"]),
        read_batch()
            .var_as("r", ordered().values(vec!["name"]))
            .returning(["r"]),
    );
    // Edges, and expansions that change the element kind.
    assert_rewrites_to(
        read_batch()
            .var_as("links", users().out_e(Some("FOLLOWS")).in_n())
            .var_as("r", g().n(NodeRef::var("links")).limit(3_usize).id())
            .returning(["r"]),
        read_batch()
            .var_as(
                "r",
                users().out_e(Some("FOLLOWS")).in_n().limit(3_usize).id(),
            )
            .returning(["r"]),
    );
    assert_rewrites_to(
        read_batch()
            .var_as("links", g().e_with_label("FOLLOWS").dedup())
            .var_as("r", g().e(EdgeRef::var("links")).count())
            .returning(["r"]),
        read_batch()
            .var_as("r", g().e_with_label("FOLLOWS").dedup().count())
            .returning(["r"]),
    );
}

#[test]
fn chained_variables_inline_into_each_other() {
    assert_rewrites_to(
        read_batch()
            .var_as("a", users())
            .var_as("b", g().n(NodeRef::var("a")).where_(Predicate::eq("x", 1)))
            .var_as("r", g().n(NodeRef::var("b")).limit(5_usize).id())
            .returning(["r"]),
        read_batch()
            .var_as(
                "r",
                users().where_(Predicate::eq("x", 1)).limit(5_usize).id(),
            )
            .returning(["r"]),
    );
}

#[test]
fn variables_stay_materialized_when_inlining_would_change_or_repeat_work() {
    let consumer = || g().n(NodeRef::var("v")).limit(5_usize).id();
    for batch in [
        // Two unbounded consumers would each read the whole source.
        read_batch()
            .var_as("v", users())
            .var_as("r", g().n(NodeRef::var("v")).id())
            .var_as("s", g().n(NodeRef::var("v")).values(vec!["name"]))
            .returning(["r", "s"]),
        // A count and a sorted page would each read the whole source.
        read_batch()
            .var_as("v", users())
            .var_as("total", g().n(NodeRef::var("v")).count())
            .var_as(
                "page",
                g().n(NodeRef::var("v"))
                    .order_by("created_at", Order::Desc)
                    .limit(10_usize)
                    .id(),
            )
            .returning(["total", "page"]),
        // A filter below the window can read the whole source too.
        read_batch()
            .var_as("v", users())
            .var_as("total", g().n(NodeRef::var("v")).count())
            .var_as(
                "page",
                g().n(NodeRef::var("v"))
                    .where_(Predicate::eq("x", 1))
                    .limit(10_usize)
                    .id(),
            )
            .returning(["total", "page"]),
        read_batch()
            .var_as("v", users())
            .var_as("a", g().n(NodeRef::var("v")).count())
            .var_as("b", g().n(NodeRef::var("v")).out(Some("FOLLOWS")).count())
            .returning(["a", "b"]),
        // Two pages planned apart could see the rows in different orders and
        // overlap; one materialized list keeps them disjoint.
        read_batch()
            .var_as("v", users())
            .var_as("p1", g().n(NodeRef::var("v")).range(0_usize, 10_usize).id())
            .var_as(
                "p2",
                g().n(NodeRef::var("v")).range(10_usize, 20_usize).id(),
            )
            .returning(["p1", "p2"]),
        // A windowed or sorted definition picks its rows by plan order.
        read_batch()
            .var_as("v", users().limit(100_usize))
            .var_as("total", g().n(NodeRef::var("v")).count())
            .var_as("any", g().n(NodeRef::var("v")).exists())
            .returning(["total", "any"]),
        read_batch()
            .var_as("v", users().order_by("created_at", Order::Desc))
            .var_as("total", g().n(NodeRef::var("v")).count())
            .var_as("page", g().n(NodeRef::var("v")).limit(10_usize).id())
            .returning(["total", "page"]),
        // Another kind of read needs the materialized set.
        read_batch()
            .var_as("v", users())
            .var_as("r", consumer())
            .var_as("s", users().within("v").count())
            .returning(["r", "s"]),
        // The consumer reads the variable before it is written.
        read_batch()
            .var_as("r", consumer())
            .var_as("v", users())
            .returning(["r"]),
        // The name is written twice.
        read_batch()
            .var_as("v", users())
            .var_as("v", users().limit(1_usize))
            .var_as("r", consumer())
            .returning(["r"]),
        read_batch()
            .var_as("v", users())
            .var_as("w", users().as_("v").count())
            .var_as("r", consumer())
            .returning(["r", "w"]),
        // Conditions decide whether the definition or the consumer runs.
        read_batch()
            .var_as_if("v", BatchCondition::VarEmpty("x".into()), users())
            .var_as("r", consumer())
            .returning(["r"]),
        read_batch()
            .var_as("v", users())
            .var_as_if("r", BatchCondition::VarMinSize("v".into(), 1), consumer())
            .returning(["r"]),
        read_batch()
            .var_as("v", users())
            .var_as("x", users().limit(1_usize))
            .var_as_if("r", BatchCondition::PrevNotEmpty, consumer())
            .returning(["r", "x"]),
        // Annotated or binding rows are not plain element streams.
        read_batch()
            .var_as(
                "v",
                g().vector_search_nodes("User", "embedding", vec![1.0_f32], 5_usize, None),
            )
            .var_as("r", consumer())
            .returning(["r"]),
        read_batch()
            .var_as("v", users().as_("w"))
            .var_as("r", consumer())
            .returning(["r", "w"]),
        // A node stream read as edges yields nothing, which inlining would
        // change.
        read_batch()
            .var_as("v", users())
            .var_as("r", g().e(EdgeRef::var("v")).count())
            .returning(["r"]),
        // A consumer inside a for-each body runs once per item.
        read_batch()
            .var_as("v", users())
            .for_each_param("items", read_batch().var_as("r", consumer()))
            .returning(Vec::<String>::new()),
    ] {
        assert_unchanged(&batch);
    }
}

#[test]
fn writes_between_a_definition_and_its_consumer_keep_it_materialized() {
    let batch = write_batch()
        .var_as("v", users())
        .var_as("new", g().add_n("User", vec![("name", "z")]))
        .var_as("r", g().n(NodeRef::var("v")).count())
        .returning(["r"]);
    assert_write_unchanged(&batch);
    // With the write before the definition, both see the same graph.
    let batch = write_batch()
        .var_as("new", g().add_n("User", vec![("name", "z")]))
        .var_as("v", users())
        .var_as("r", g().n(NodeRef::var("v")).count())
        .returning(["r"]);
    let entries = streaming_entries(
        &batch.entries,
        &batch.returns,
        &context::PlannerLimits::default(),
        &context::Unstoppable,
    )
    .unwrap()
    .into_owned();
    assert_eq!(entries.len(), 2, "{entries:#?}");
}

#[test]
fn consumers_that_can_see_path_history_keep_the_variable_materialized() {
    // `n(v)` starts each row's path afresh, while the inlined traversal
    // keeps the definition's hops, so any consumer that may look at the path
    // keeps `v` materialized.
    fn reading_v<S: helix_ast::traversal::TraversalState>(
        consumer: helix_ast::traversal::Traversal<S>,
    ) -> ReadBatch {
        read_batch()
            .var_as("v", g().n(0_u64).out(Some("L")).out(Some("L")))
            .var_as("r", consumer)
            .returning(["r"])
    }
    let two_hops = || g().n(0_u64).out(Some("L")).out(Some("L"));
    let var = || g().n(NodeRef::var("v"));
    for batch in [
        reading_v(var().simple_path().count()),
        reading_v(var().path()),
        reading_v(var().out(Some("L")).path()),
        reading_v(var().dedup().simple_path().id()),
        reading_v(
            var()
                .repeat(RepeatConfig::new(sub().out(Some("L")).simple_path()).times(1))
                .count(),
        ),
        reading_v(var().union(vec![sub().path()])),
        reading_v(var().coalesce(vec![sub().simple_path()])),
        reading_v(var().optional(sub().out(Some("L")).path())),
        reading_v(var().choose(Predicate::eq("x", 1), sub().path(), None)),
        reading_v(var().choose(Predicate::eq("x", 1), sub(), Some(sub().simple_path()))),
    ] {
        assert_unchanged(&batch);
    }
    // `other_n` picks the endpoint the path did not arrive from.
    assert_unchanged(
        &read_batch()
            .var_as("es", g().n(1_u64).out_e(Some("L")))
            .var_as("r", g().e(EdgeRef::var("es")).other_n().id())
            .returning(["r"]),
    );
    // A chain stops at the first consumer that can see the path; the links
    // before it still inline.
    assert_rewrites_to(
        read_batch()
            .var_as("a", g().n(0_u64).out(Some("L")))
            .var_as("v", g().n(NodeRef::var("a")).out(Some("L")))
            .var_as("r", g().n(NodeRef::var("v")).path())
            .returning(["r"]),
        read_batch()
            .var_as("v", two_hops())
            .var_as("r", g().n(NodeRef::var("v")).path())
            .returning(["r"]),
    );
}

#[test]
fn consumers_read_with_their_history_keep_the_variable_materialized() {
    // A consumer's rows keep the spliced definition's hops, and `select`
    // and `inject` hand its rows on unchanged, so a consumer whose own name
    // they read keeps `v` materialized however history-blind its steps are.
    let two_hops = || g().n(0_u64).out(Some("L")).out(Some("L"));
    let var = || g().n(NodeRef::var("v"));
    for consumer in [var(), var().has_label("Node"), var().dedup()] {
        for reader in [
            g().inject("r").path().into_ast(),
            g().inject("r").simple_path().count().into_ast(),
            g().n(0_u64).select("r").path().into_ast(),
            g().n(0_u64).inject("r").path().into_ast(),
            // Any read but a source keeps it, though these see only IDs.
            g().n(NodeRef::All).within("r").id().into_ast(),
            g().n(NodeRef::All).without("r").id().into_ast(),
        ] {
            assert_unchanged(&raw(
                vec![
                    ("v", two_hops().into_ast()),
                    ("r", consumer.clone().into_ast()),
                    ("x", reader),
                ],
                &["x"],
            ));
        }
    }
    // Read from a for-each body too.
    assert_unchanged(
        &read_batch()
            .var_as("v", two_hops())
            .var_as("r", var())
            .for_each_param("items", read_batch().var_as("x", g().inject("r").path()))
            .returning(Vec::<String>::new()),
    );
    // Edges: `other_n` after `inject` picks the endpoint the path did not
    // arrive from.
    let other_n_of_r = AstNode::Id {
        input: Box::new(AstNode::OtherN {
            input: Box::new(AstNode::Inject {
                input: None,
                variable: "r".to_owned(),
            }),
        }),
    };
    assert_unchanged(&raw(
        vec![
            ("es", g().n(1_u64).out_e(Some("L")).into_ast()),
            ("r", g().e(EdgeRef::var("es")).into_ast()),
            ("x", other_n_of_r),
        ],
        &["x"],
    ));
    // A chain stops before the link read with its history; the links before
    // it inline into it, since `n(var)` reads of a link start afresh.
    assert_rewrites_to(
        read_batch()
            .var_as("a", g().n(0_u64).out(Some("L")))
            .var_as("b", g().n(NodeRef::var("a")).out(Some("L")))
            .var_as("r", g().n(NodeRef::var("b")))
            .var_as("x", g().inject("r").path())
            .returning(["x"]),
        read_batch()
            .var_as("b", two_hops())
            .var_as("r", g().n(NodeRef::var("b")))
            .var_as("x", g().inject("r").path())
            .returning(["x"]),
    );
    // Reads of the consumer as a source, in a condition or in `returning`
    // see no history, so `v` still inlines.
    assert_rewrites_to(
        read_batch()
            .var_as("v", two_hops())
            .var_as("r", var())
            .var_as("x", g().n(NodeRef::var("r")).path())
            .var_as_if(
                "y",
                BatchCondition::VarNotEmpty("r".to_owned()),
                g().n(0_u64).id(),
            )
            .returning(["r", "x", "y"]),
        read_batch()
            .var_as("r", two_hops())
            .var_as("x", g().n(NodeRef::var("r")).path())
            .var_as_if(
                "y",
                BatchCondition::VarNotEmpty("r".to_owned()),
                g().n(0_u64).id(),
            )
            .returning(["r", "x", "y"]),
    );
}

#[test]
fn consumptions_classify_by_the_first_step_above_the_source() {
    let var = || g().n(NodeRef::var("v"));
    let param = || helix_ast::expr::Expr::param("n");
    for (consumer, expected) in [
        (var().exists().into_ast(), Consumption::Probe),
        (var().dedup().exists().into_ast(), Consumption::Probe),
        (
            var().limit(MAX_PAGE_ROWS).id().into_ast(),
            Consumption::Page,
        ),
        (
            var().dedup().limit(1_usize).id().into_ast(),
            Consumption::Page,
        ),
        (
            var().range(10_usize, MAX_PAGE_ROWS).id().into_ast(),
            Consumption::Page,
        ),
        (
            var().limit(MAX_PAGE_ROWS + 1).id().into_ast(),
            Consumption::Window,
        ),
        (
            var().limit(1_000_000_usize).values(vec!["x"]).into_ast(),
            Consumption::Window,
        ),
        (
            var().range(0_usize, MAX_PAGE_ROWS + 1).id().into_ast(),
            Consumption::Window,
        ),
        (var().limit(param()).id().into_ast(), Consumption::Window),
        (
            var().range(0_usize, param()).id().into_ast(),
            Consumption::Window,
        ),
        (var().id().into_ast(), Consumption::Full),
        (var().count().into_ast(), Consumption::Full),
        (
            var().skip(1_usize).limit(1_usize).id().into_ast(),
            Consumption::Full,
        ),
        (
            var()
                .where_(Predicate::eq("x", 1))
                .limit(1_usize)
                .id()
                .into_ast(),
            Consumption::Full,
        ),
        (var().into_ast(), Consumption::Full),
    ] {
        assert_eq!(Consumption::of(&consumer), expected, "{consumer:#?}");
    }
}

#[test]
fn only_short_pages_count_as_bounded_reads() {
    let var = || g().n(NodeRef::var("v"));
    let with_a_list = |page: helix_ast::traversal::Traversal<helix_ast::traversal::Terminal>| {
        read_batch()
            .var_as("v", users())
            .var_as("a", var().id())
            .var_as("b", page)
            .returning(["a", "b"])
    };
    // A page this long reads about as much as the whole label, so next to a
    // full read it keeps `v` materialized: the label is read once.
    for page in [
        var().limit(1_000_000_usize).values(vec!["x"]),
        var().limit(MAX_PAGE_ROWS + 1).id(),
        var().range(5_usize, MAX_PAGE_ROWS + 1).id(),
        var().limit(helix_ast::expr::Expr::param("n")).id(),
    ] {
        assert_unchanged(&with_a_list(page));
    }
    // A short page reads at most `MAX_PAGE_ROWS` rows on top of the full
    // read.
    assert_rewrites_to(
        with_a_list(var().limit(MAX_PAGE_ROWS).values(vec!["x"])),
        read_batch()
            .var_as("a", users().id())
            .var_as("b", users().limit(MAX_PAGE_ROWS).values(vec!["x"]))
            .returning(["a", "b"]),
    );
    // A long window is still a window: next to a page the two could each
    // see the rows in a different order.
    assert_unchanged(
        &read_batch()
            .var_as("v", users())
            .var_as("a", var().exists())
            .var_as("b", var().limit(MAX_PAGE_ROWS + 1).id())
            .var_as("c", var().limit(5_usize).id())
            .returning(["a", "b", "c"]),
    );
    // Alone, a consumer reads the source once whatever its window.
    assert_rewrites_to(
        read_batch()
            .var_as("v", users())
            .var_as("b", var().limit(1_000_000_usize).id())
            .returning(["b"]),
        read_batch()
            .var_as("b", users().limit(1_000_000_usize).id())
            .returning(["b"]),
    );
    // Probes still read one row each next to a long window.
    assert_rewrites_to(
        read_batch()
            .var_as("v", users())
            .var_as("a", var().exists())
            .var_as("b", var().limit(1_000_000_usize).id())
            .returning(["a", "b"]),
        read_batch()
            .var_as("a", users().exists())
            .var_as("b", users().limit(1_000_000_usize).id())
            .returning(["a", "b"]),
    );
}

#[test]
fn history_blind_consumers_inline_expanded_definitions() {
    let two_hops = || g().n(0_u64).out(Some("L")).out(Some("L"));
    assert_rewrites_to(
        read_batch()
            .var_as("v", two_hops())
            .var_as(
                "r",
                g().n(NodeRef::var("v"))
                    .both(Some("L"))
                    .dedup()
                    .order_by("x", Order::Asc)
                    .values(vec!["x"]),
            )
            .returning(["r"]),
        read_batch()
            .var_as(
                "r",
                two_hops()
                    .both(Some("L"))
                    .dedup()
                    .order_by("x", Order::Asc)
                    .values(vec!["x"]),
            )
            .returning(["r"]),
    );
    // `in_n`/`out_n` read the edge itself, not the path.
    assert_rewrites_to(
        read_batch()
            .var_as("es", g().n(1_u64).out_e(Some("L")))
            .var_as("r", g().e(EdgeRef::var("es")).in_n().id())
            .returning(["r"]),
        read_batch()
            .var_as("r", g().n(1_u64).out_e(Some("L")).in_n().id())
            .returning(["r"]),
    );
}

/// A read batch of raw `(name, root)` entries, for roots the typed builder
/// does not offer.
fn raw(entries: Vec<(&str, AstNode)>, returns: &[&str]) -> ReadBatch {
    ReadBatch::try_from_parts(
        entries
            .into_iter()
            .map(|(name, root)| {
                BatchEntry::Query(Box::new(NamedQuery {
                    name: Some(name.to_owned()),
                    root,
                    condition: None,
                }))
            })
            .collect(),
        returns.iter().map(|name| (*name).to_owned()).collect(),
    )
    .unwrap()
}

#[test]
fn both_on_an_edge_keeps_the_variable_materialized() {
    // On an edge `both` plans as `other_n`: it picks the endpoint the path
    // did not arrive from. The typed builder only offers `both` on nodes,
    // but the AST and the untyped SDKs accept it after `e(var)`.
    let both = |input: AstNode, label: Option<&str>| AstNode::Both {
        input: Box::new(input),
        label: label.map(str::to_owned),
    };
    let id = |input: AstNode| AstNode::Id {
        input: Box::new(input),
    };
    let out_edges = || g().n(1_u64).out_e(Some("L"));
    let es = || g().e(EdgeRef::var("es"));
    for consumer in [
        id(both(es().into_ast(), None)),
        id(both(es().into_ast(), Some("L"))),
        id(both(es().has_label("L").into_ast(), None)),
        id(both(es().edge_has_label("L").dedup().into_ast(), None)),
        id(both(both(es().into_ast(), None), None)),
    ] {
        assert_unchanged(&raw(
            vec![("es", out_edges().into_ast()), ("r", consumer)],
            &["r"],
        ));
    }
    // `es` would inline into `v = e(es).both()`, which may then not be
    // inlined itself.
    assert_unchanged(&raw(
        vec![
            ("es", out_edges().into_ast()),
            ("v", both(es().into_ast(), None)),
            ("r", g().n(NodeRef::var("v")).id().into_ast()),
        ],
        &["r"],
    ));
    // On the nodes an edge leads to, `both` reads no history.
    assert_eq!(
        rewritten(&raw(
            vec![
                ("es", out_edges().into_ast()),
                ("r", id(both(es().out_n().into_ast(), None))),
            ],
            &["r"],
        )),
        raw(
            vec![("r", id(both(out_edges().out_n().into_ast(), None)))],
            &["r"],
        )
        .entries()
    );
}

#[test]
fn probes_of_more_labels_than_an_index_union_reads_keep_the_variable_materialized() {
    let labels = |count: usize| {
        g().n_where(Predicate::is_in(
            "$label",
            helix_ast::value::PropertyValue::StringArray(
                (0..count).map(|label| format!("L{label}")).collect(),
            ),
        ))
    };
    // Two probes and a count: inlined only if every probe reads just the
    // rows it returns.
    let inlined = |definition: helix_ast::traversal::Traversal, limits: context::PlannerLimits| {
        let batch = read_batch()
            .var_as("v", definition)
            .var_as("a", g().n(NodeRef::var("v")).exists())
            .var_as("b", g().n(NodeRef::var("v")).exists())
            .var_as("c", g().n(NodeRef::var("v")).count())
            .returning(["a", "b", "c"]);
        match streaming_entries(
            batch.entries(),
            batch.returns(),
            &limits,
            &context::Unstoppable,
        )
        .unwrap()
        {
            Cow::Owned(entries) => {
                assert_eq!(entries.len(), 3, "{entries:#?}");
                true
            }
            Cow::Borrowed(_) => false,
        }
    };
    let limited = |branches| context::PlannerLimits {
        max_index_union_branches: context::IndexUnionBranchLimit::from_usize(branches),
    };
    // Up to the union limit the labels are read as bitmaps; past it, or with
    // unions disabled, the source is a full scan plus a filter.
    assert!(inlined(labels(64), context::PlannerLimits::default()));
    assert!(!inlined(labels(65), context::PlannerLimits::default()));
    assert!(inlined(labels(3), limited(3)));
    assert!(!inlined(labels(4), limited(3)));
    assert!(!inlined(labels(2), limited(0)));
    // One label, or none, needs no union.
    assert!(inlined(labels(1), limited(0)));
    assert!(inlined(users(), limited(0)));
    assert!(inlined(labels(0), limited(0)));
}

/// `v = definition` read by `probes` probes, each returned.
fn probed(definition: helix_ast::traversal::Traversal, probes: usize) -> ReadBatch {
    (0..probes)
        .fold(read_batch().var_as("v", definition), |batch, probe| {
            batch.var_as(&format!("p{probe}"), g().n(NodeRef::var("v")).exists())
        })
        .returning((0..probes).map(|probe| format!("p{probe}")))
}

#[test]
fn copies_of_definitions_stay_within_the_byte_cap() {
    // Every probe but the last copies the definition, so a long label read
    // by many probes is only inlined while the copies fit the cap.
    let long = || g().n_with_label("x".repeat(64 * 1024));
    let fitting = MAX_COPIED_BYTES / serde_json::to_vec(&long().into_ast()).unwrap().len() + 1;
    assert_eq!(rewritten(&probed(long(), fitting)).len(), fitting);
    assert_unchanged(&probed(long(), fitting + 1));
    // The cap is batch-wide: of two definitions that each fit alone, the
    // second stays materialized.
    let half = || g().n_with_label("x".repeat(MAX_COPIED_BYTES * 3 / 5));
    let batch = read_batch()
        .var_as("v", half())
        .var_as("a", g().n(NodeRef::var("v")).exists())
        .var_as("b", g().n(NodeRef::var("v")).exists())
        .var_as("w", half())
        .var_as("c", g().n(NodeRef::var("w")).exists())
        .var_as("d", g().n(NodeRef::var("w")).exists())
        .returning(["a", "b", "c", "d"]);
    assert_rewrites_to(
        batch,
        read_batch()
            .var_as("a", half().exists())
            .var_as("b", half().exists())
            .var_as("w", half())
            .var_as("c", g().n(NodeRef::var("w")).exists())
            .var_as("d", g().n(NodeRef::var("w")).exists())
            .returning(["a", "b", "c", "d"]),
    );
    // A definition counts the sources inlined into it: `a` moves into `b`,
    // whose copies would then each hold the long label.
    let chained = (0..fitting + 1)
        .fold(
            read_batch()
                .var_as("a", long())
                .var_as("v", g().n(NodeRef::var("a"))),
            |batch, probe| batch.var_as(&format!("p{probe}"), g().n(NodeRef::var("v")).exists()),
        )
        .returning((0..fitting + 1).map(|probe| format!("p{probe}")));
    let entries = rewritten(&chained);
    assert_eq!(entries, probed(long(), fitting + 1).entries());
}

#[test]
fn a_huge_label_list_read_by_many_probes_is_not_copied() {
    // 100k labels within a raised union limit are dense, so only the byte
    // cap stops 999 copies of them being made and planned.
    let limits = context::PlannerLimits {
        max_index_union_branches: context::IndexUnionBranchLimit::from_usize(1_000_000),
    };
    let batch = probed(
        g().n_where(Predicate::is_in(
            "$label",
            helix_ast::value::PropertyValue::StringArray(
                (0..100_000).map(|label| format!("Label{label}")).collect(),
            ),
        )),
        1_000,
    );
    let started = std::time::Instant::now();
    assert!(matches!(
        streaming_entries(
            batch.entries(),
            batch.returns(),
            &limits,
            &context::Unstoppable,
        ),
        Ok(Cow::Borrowed(_))
    ));
    assert!(started.elapsed() < std::time::Duration::from_secs(10));
    // A few probes of a short list still inline.
    let few = probed(
        g().n_where(Predicate::is_in(
            "$label",
            helix_ast::value::PropertyValue::StringArray(vec!["A".to_owned(), "B".to_owned()]),
        )),
        3,
    );
    assert_eq!(
        streaming_entries(few.entries(), few.returns(), &limits, &context::Unstoppable)
            .unwrap()
            .len(),
        3
    );
}

#[test]
fn several_probes_of_a_filtered_source_keep_it_materialized() {
    // Each `exists` of a filtered source may scan the whole label finding
    // nothing, so inlining would read it three times instead of once.
    let nobody = || users().where_(Predicate::eq("email", "nobody"));
    let var = || g().n(NodeRef::var("v"));
    for definition in [
        nobody(),
        g().n_with_label_where("User", Predicate::eq("email", "nobody")),
        g().n(NodeRef::param("ids")),
        users().out(Some("FOLLOWS")),
    ] {
        assert_unchanged(
            &read_batch()
                .var_as("v", definition.clone())
                .var_as("a", var().exists())
                .var_as("b", var().exists())
                .var_as("c", var().count())
                .returning(["a", "b", "c"]),
        );
        assert_unchanged(
            &read_batch()
                .var_as("v", definition.clone())
                .var_as("a", var().exists())
                .var_as("c", var().count())
                .returning(["a", "c"]),
        );
        assert_unchanged(
            &read_batch()
                .var_as("v", definition.clone())
                .var_as("a", var().exists())
                .var_as("p", var().limit(1_usize).id())
                .returning(["a", "p"]),
        );
        // One consumer reads it once either way.
        assert_eq!(
            rewritten(
                &read_batch()
                    .var_as("v", definition)
                    .var_as("a", var().exists())
                    .returning(["a"]),
            )
            .len(),
            1
        );
    }
    // Probes and a page of a whole label read only the rows they return.
    assert_rewrites_to(
        read_batch()
            .var_as("v", users())
            .var_as("a", var().exists())
            .var_as("b", var().exists())
            .var_as("p", var().limit(2_usize).id())
            .var_as("c", var().count())
            .returning(["a", "b", "p", "c"]),
        read_batch()
            .var_as("a", users().exists())
            .var_as("b", users().exists())
            .var_as("p", users().limit(2_usize).id())
            .var_as("c", users().count())
            .returning(["a", "b", "p", "c"]),
    );
    assert_rewrites_to(
        read_batch()
            .var_as("v", g().n(NodeRef::All))
            .var_as("a", var().exists())
            .var_as("c", var().count())
            .returning(["a", "c"]),
        read_batch()
            .var_as("a", g().n(NodeRef::All).exists())
            .var_as("c", g().n(NodeRef::All).count())
            .returning(["a", "c"]),
    );
}

/// `a0 = N<User>`, then `a{i} = n(a{i-1})` followed by `step`, then a count
/// of the last link.
fn chain(
    links: usize,
    step: fn(helix_ast::traversal::Traversal) -> helix_ast::traversal::Traversal,
) -> ReadBatch {
    (1..links)
        .fold(read_batch().var_as("a0", users()), |batch, link| {
            batch.var_as(
                &format!("a{link}"),
                step(g().n(NodeRef::var(format!("a{}", link - 1)))),
            )
        })
        .var_as("r", g().n(NodeRef::var(format!("a{}", links - 1))).count())
        .returning(["r"])
}

fn steps(entry: &BatchEntry) -> usize {
    let BatchEntry::Query(query) = entry else {
        unreachable!("chains are top level");
    };
    std::iter::successors(Some(&query.root), |node| step(node).0).count()
}

#[test]
fn a_long_chain_resolves_in_one_pass() {
    let links = 20_000;
    let batch = chain(links, |link| link);
    let polls = std::cell::Cell::new(0_usize);
    let control = || {
        polls.set(polls.get() + 1);
        false
    };
    let started = std::time::Instant::now();
    let entries = streaming_entries(
        batch.entries(),
        batch.returns(),
        &context::PlannerLimits::default(),
        &control,
    )
    .unwrap()
    .into_owned();
    // Rescanning the batch once per link took minutes; one pass takes
    // milliseconds.
    assert!(started.elapsed() < std::time::Duration::from_secs(10));
    assert_eq!(
        entries,
        read_batch()
            .var_as("r", users().count())
            .returning(["r"])
            .entries()
    );
    // One poll up front and one per entry of the find and apply passes.
    assert_eq!(polls.get(), 1 + 2 * (links + 1));
}

/// Levels `entry` nests, itself the first, as `check_nesting` counts them.
fn depth(entry: &BatchEntry) -> usize {
    let BatchEntry::Query(query) = entry else {
        unreachable!("these batches are top level");
    };
    1 + query.root.nesting_depth()
}

#[test]
fn inlining_stops_at_the_step_cap() {
    let links = 3 * MAX_INLINED_STEPS;
    let batch = chain(links, |link| link.out(Some("L")));
    assert!(helix_ast::query::QueryRequest::read(batch.clone())
        .check_nesting()
        .is_ok());
    let entries = rewritten(&batch);
    assert!(entries
        .iter()
        .all(|entry| steps(entry) <= MAX_INLINED_STEPS && depth(entry) <= MAX_INLINED_DEPTH));
    // `a{k}` spliced is the label scan and `k` expansions, so links up to
    // the one that would push its consumer past the cap inline into that
    // consumer, which then has exactly the cap and stays materialized. Every
    // later link reads a materialized variable, so it is not a plain stream
    // and stays too.
    let capped = MAX_INLINED_STEPS - 1;
    assert_eq!(entries.len(), links - capped + 1);
    let BatchEntry::Query(first) = &entries[0] else {
        unreachable!("chains are top level");
    };
    assert_eq!(first.name.as_deref(), Some(format!("a{capped}").as_str()));
    assert_eq!(steps(&entries[0]), MAX_INLINED_STEPS);
    // The step cap binds long before the depth cap: one level per step.
    assert!(depth(&entries[0]) < MAX_INLINED_DEPTH);
    // A consumer one step too long for the definition is not inlined into,
    // and one step shorter is.
    let after = |outs: usize| {
        read_batch()
            .var_as("v", users())
            .var_as("r", counted_after("v", outs).count())
            .returning(["r"])
    };
    // The label scan, the expansions and the count.
    assert_unchanged(&after(MAX_INLINED_STEPS - 1));
    let entries = rewritten(&after(MAX_INLINED_STEPS - 2));
    assert_eq!(
        entries,
        read_batch()
            .var_as(
                "r",
                (0..MAX_INLINED_STEPS - 2)
                    .fold(users(), |traversal, _| traversal.out(Some("L")))
                    .count()
            )
            .returning(["r"])
            .entries()
    );
    assert_eq!(steps(&entries[0]), MAX_INLINED_STEPS);
}

#[test]
fn the_step_cap_is_the_longest_entry_a_json_request_can_send() {
    // `n(all)` then `dedup`s: each step two JSON levels, the source too.
    let request = |steps: usize| {
        let entry = (1..steps).fold(g().n(NodeRef::All), |traversal, _| traversal.dedup());
        helix_ast::query::QueryRequest::read(read_batch().var_as("r", entry).returning(["r"]))
            .to_json_string()
            .unwrap()
    };
    // Unoptimized serde needs more than the default stack this deep.
    std::thread::Builder::new()
        .stack_size(64 << 20)
        .spawn(move || {
            let longest = request(MAX_INLINED_STEPS);
            let parsed =
                helix_ast::query::QueryRequest::from_json_slice(longest.as_bytes()).unwrap();
            let helix_ast::batch::BatchQuery::Read(batch) = parsed.query() else {
                unreachable!("a read request parses as a read");
            };
            assert_eq!(steps(&batch.entries()[0]), MAX_INLINED_STEPS);
            let too_long = request(MAX_INLINED_STEPS + 1);
            assert!(helix_ast::query::QueryRequest::from_json_slice(too_long.as_bytes()).is_err());
        })
        .unwrap()
        .join()
        .unwrap();
}

/// A filter nesting `depth` levels: `name == "a"` under `Not`s.
fn nested_filter(depth: usize) -> Predicate {
    // `Eq`, its expressions and the value take three levels.
    (3..depth).fold(Predicate::eq("name", "a"), |predicate, _| {
        Predicate::not(predicate)
    })
}

/// `n(name)` followed by `outs` expansions, then a count.
fn counted_after(name: &str, outs: usize) -> helix_ast::traversal::Traversal {
    (0..outs).fold(g().n(NodeRef::var(name)), |traversal, _| {
        traversal.out(Some("L"))
    })
}

#[test]
fn deep_filters_count_towards_the_depth_cap() {
    // A definition nesting 250 levels in its filter alone, and a consumer
    // with 101 steps above its source: each is within the bound a request is
    // checked against, and together within the step cap, but spliced they
    // nest 352 levels.
    let definition = g().n_where(nested_filter(249));
    assert_eq!(definition.clone().into_ast().nesting_depth(), 250);
    let batch = read_batch()
        .var_as("v", definition.clone())
        .var_as("r", counted_after("v", 100).count())
        .returning(["r"]);
    assert!(helix_ast::query::QueryRequest::read(batch.clone())
        .check_nesting()
        .is_ok());
    assert_unchanged(&batch);
    // Right at the cap: the entry, three expansions and the count, then the
    // 250 levels of the definition make 255, so it inlines.
    let batch = read_batch()
        .var_as("v", definition.clone())
        .var_as("r", counted_after("v", 3).count())
        .returning(["r"]);
    let expected = (0..3)
        .fold(definition.clone(), |traversal, _| traversal.out(Some("L")))
        .count();
    assert_rewrites_to(
        batch.clone(),
        read_batch().var_as("r", expected).returning(["r"]),
    );
    assert_eq!(depth(&rewritten(&batch)[0]), MAX_INLINED_DEPTH);
    // One more expansion is one level past it.
    assert_unchanged(
        &read_batch()
            .var_as("v", definition)
            .var_as("r", counted_after("v", 4).count())
            .returning(["r"]),
    );
}

#[test]
fn a_spliced_source_counts_its_own_depth_towards_the_cap() {
    // `v` nests 250 levels and inlines into `w`, which then nests 251: its
    // own levels are not enough to bound what it would splice into `r`.
    let definition = g().n_where(nested_filter(249));
    let chained = |outs| {
        read_batch()
            .var_as("v", definition.clone())
            .var_as("w", g().n(NodeRef::var("v")).out(Some("L")))
            .var_as("r", counted_after("w", outs).count())
            .returning(["r"])
    };
    let w = definition.clone().out(Some("L"));
    // The entry, two expansions and the count leave 251 levels for `w`.
    let expected = (0..2)
        .fold(w.clone(), |traversal, _| traversal.out(Some("L")))
        .count();
    let entries = rewritten(&chained(2));
    assert_eq!(
        entries,
        read_batch()
            .var_as("r", expected)
            .returning(["r"])
            .entries()
    );
    assert_eq!(depth(&entries[0]), MAX_INLINED_DEPTH);
    // One more and `w` stays materialized, though `v` still inlines into it.
    assert_rewrites_to(
        chained(3),
        read_batch()
            .var_as("w", w)
            .var_as("r", counted_after("w", 3).count())
            .returning(["r"]),
    );
}

#[test]
fn a_stopped_control_stops_the_rewrite() {
    let batch = chain(1_000, |link| link);
    let polls = std::cell::Cell::new(0_usize);
    let control = || {
        polls.set(polls.get() + 1);
        polls.get() > 100
    };
    assert!(matches!(
        streaming_entries(
            batch.entries(),
            batch.returns(),
            &context::PlannerLimits::default(),
            &control
        ),
        Err(error::PlannerError::PlanningStopped)
    ));
    assert_eq!(polls.get(), 101);
    // Stopped before anything else, too, and while removing captures.
    assert!(matches!(
        streaming_entries(
            batch.entries(),
            batch.returns(),
            &context::PlannerLimits::default(),
            &|| true
        ),
        Err(error::PlannerError::PlanningStopped)
    ));
    let captured = read_batch()
        .var_as("r", users().as_("u").count())
        .returning(["r"]);
    let polls = std::cell::Cell::new(0_usize);
    let control = || {
        polls.set(polls.get() + 1);
        polls.get() > 1
    };
    assert!(matches!(
        streaming_entries(
            captured.entries(),
            captured.returns(),
            &context::PlannerLimits::default(),
            &control
        ),
        Err(error::PlannerError::PlanningStopped)
    ));
}
