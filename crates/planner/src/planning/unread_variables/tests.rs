use std::borrow::Cow;

use helix_ast::batch::{read_batch, write_batch, BatchCondition, ReadBatch, WriteBatch};
use helix_ast::expr::Predicate;
use helix_ast::graph::{EdgeRef, NodeRef};
use helix_ast::traversal::{g, sub, Order};

use super::*;

fn rewritten(batch: &ReadBatch) -> Vec<BatchEntry> {
    streaming_entries(batch.entries(), batch.returns()).into_owned()
}

fn assert_rewrites_to(batch: ReadBatch, expected: ReadBatch) {
    assert_eq!(rewritten(&batch), expected.entries(), "{batch:#?}");
}

fn assert_unchanged(batch: &ReadBatch) {
    assert!(
        matches!(
            streaming_entries(batch.entries(), batch.returns()),
            Cow::Borrowed(_)
        ),
        "{batch:#?}"
    );
}

fn assert_write_unchanged(batch: &WriteBatch) {
    assert!(
        matches!(
            streaming_entries(&batch.entries, &batch.returns),
            Cow::Borrowed(_)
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
    let entries = streaming_entries(&batch.entries, &batch.returns).into_owned();
    assert_eq!(entries.len(), 2, "{entries:#?}");
}
