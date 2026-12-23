//! Steps after a source the planner knows is empty, reached through public
//! requests.
//!
//! The planner can prove some sources empty before anything runs: no IDs, a
//! filter no element can pass, a window that keeps nothing. Such a source must
//! read exactly like one whose rows are all filtered out while the query runs,
//! whatever follows it. Every case here is one pipeline run over both, so the
//! rows, counts, captures, writes and errors of the second define those of the
//! first. That includes the steps that still return rows over no input: the
//! `else` of a `choose` and a `repeat` body run once over the empty stream, so
//! a body that reads a variable returns that variable's rows.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::rc::Rc;

use db::{HelixDB, HelixDbSource};
use helix_ast::batch::{self, BatchEntry, NamedQuery, ReadBatch, WriteBatch};
use helix_ast::error_code::QueryErrorCode;
use helix_ast::expr::{Predicate, StreamBound};
use helix_ast::graph::{EdgeRef, NodeRef};
use helix_ast::grep::GrepPattern;
use helix_ast::hybrid::{HybridTextArm, HybridVectorArm, RrfK};
use helix_ast::index::{IndexSpec, VectorDistanceMetric};
use helix_ast::projection::{BindingProjection, Projection};
use helix_ast::query::{QueryRequest, QueryValue};
use helix_ast::traversal::{
    self, AggregateFunction, AstNode, EmitBehavior, Order, RepeatConfig, SubTraversal,
};
use helix_ast::value::{PropertyInput, PropertyValue};
use helix_planner::{context, exec, ir, planning};

/// One named step over a stream.
#[derive(Clone)]
struct Step {
    name: String,
    apply: Rc<dyn Fn(AstNode) -> AstNode>,
}

impl Step {
    fn new(name: impl Into<String>, apply: impl Fn(Box<AstNode>) -> AstNode + 'static) -> Self {
        Self {
            name: name.into(),
            apply: Rc::new(move |input| apply(Box::new(input))),
        }
    }

    /// The step as a sub-traversal over the implicit branch input.
    fn body(&self) -> SubTraversal {
        SubTraversal {
            root: Box::new((self.apply)(AstNode::Context)),
        }
    }
}

/// A source the planner proves empty and one it cannot, which has rows that no
/// filter keeps.
struct Sources {
    known_empty: Vec<(&'static str, AstNode)>,
    filtered_out: AstNode,
}

/// How a pipeline reaches the planner: as a request entry with its parameters
/// bound, inside a `for_each` body, whose fields are bound per item, or planned
/// before its parameters have values.
#[derive(Debug, Clone, Copy)]
enum Mode {
    Entry,
    ForEach,
    Unbound,
}

const QUERY_VECTOR: [f32; 2] = [1.0, 0.0];

fn contradiction() -> Predicate {
    Predicate::and(vec![
        Predicate::eq("tenant", "a"),
        Predicate::eq("tenant", "b"),
    ])
}

/// A contradiction only once `$t` is bound: unbound, the filter runs per row.
fn bound_contradiction() -> Predicate {
    Predicate::and(vec![
        Predicate::eq("tenant", "b"),
        Predicate::eq_param("tenant", "t"),
    ])
}

/// No element has the property and no index covers it, so only running the
/// filter shows that it keeps nothing.
fn nothing_passes() -> Predicate {
    Predicate::eq("never_written", "x")
}

fn nodes() -> Sources {
    let users = |predicate: Predicate| {
        traversal::g()
            .n_with_label("User")
            .where_(predicate)
            .into_ast()
    };
    Sources {
        known_empty: vec![
            ("contradiction", users(contradiction())),
            ("bound contradiction", users(bound_contradiction())),
            (
                "contradiction over labels",
                traversal::g()
                    .n_where(Predicate::and(vec![
                        Predicate::is_in(
                            "$label",
                            PropertyValue::StringArray(vec!["User".into(), "Team".into()]),
                        ),
                        contradiction(),
                    ]))
                    .into_ast(),
            ),
            (
                "no ids",
                AstNode::Nodes {
                    reference: NodeRef::Ids(Vec::new()),
                },
            ),
            (
                "no window",
                traversal::g()
                    .n_with_label("User")
                    .limit(0_usize)
                    .into_ast(),
            ),
        ],
        filtered_out: users(nothing_passes()),
    }
}

fn edges() -> Sources {
    let follows = |predicate: Predicate| {
        traversal::g()
            .e_with_label("FOLLOWS")
            .where_(predicate)
            .into_ast()
    };
    Sources {
        known_empty: vec![
            ("contradiction", follows(contradiction())),
            ("bound contradiction", follows(bound_contradiction())),
            (
                "no ids",
                AstNode::Edges {
                    reference: EdgeRef::Ids(Vec::new()),
                },
            ),
        ],
        filtered_out: follows(nothing_passes()),
    }
}

/// Every step that keeps, reorders, rebinds or replaces the rows of a stream.
/// Steps for the other element kind stay in: both sources must reject them
/// alike.
fn stream_steps() -> Vec<Step> {
    let follows = || Some("FOLLOWS".to_owned());
    vec![
        Step::new("out", move |input| AstNode::Out {
            input,
            label: follows(),
        }),
        Step::new("in", |input| AstNode::In { input, label: None }),
        Step::new("both", |input| AstNode::Both { input, label: None }),
        Step::new("out_e", move |input| AstNode::OutE {
            input,
            label: follows(),
        }),
        Step::new("in_e", |input| AstNode::InE { input, label: None }),
        Step::new("both_e", |input| AstNode::BothE { input, label: None }),
        Step::new("out_n", |input| AstNode::OutN { input }),
        Step::new("in_n", |input| AstNode::InN { input }),
        Step::new("other_n", |input| AstNode::OtherN { input }),
        Step::new("has", |input| AstNode::Has {
            input,
            property: "status".into(),
            value: "active".into(),
        }),
        Step::new("has_label", |input| AstNode::HasLabel {
            input,
            label: "User".into(),
        }),
        Step::new("has_key", |input| AstNode::HasKey {
            input,
            property: "age".into(),
        }),
        Step::new("edge_has", |input| AstNode::EdgeHas {
            input,
            property: "status".into(),
            value: PropertyInput::from("active"),
        }),
        Step::new("edge_has_label", |input| AstNode::EdgeHasLabel {
            input,
            label: "FOLLOWS".into(),
        }),
        Step::new("where", |input| AstNode::Where {
            input,
            predicate: Predicate::eq_param("tenant", "t"),
        }),
        Step::new("where nothing", |input| AstNode::Where {
            input,
            predicate: contradiction(),
        }),
        Step::new("dedup", |input| AstNode::Dedup { input }),
        Step::new("within", |input| AstNode::Within {
            input,
            variable: "seen".into(),
        }),
        Step::new("without", |input| AstNode::Without {
            input,
            variable: "seen".into(),
        }),
        Step::new("limit", |input| AstNode::Limit {
            input,
            count: StreamBound::Literal(2),
        }),
        Step::new("limit 0", |input| AstNode::Limit {
            input,
            count: StreamBound::Literal(0),
        }),
        Step::new("skip", |input| AstNode::Skip {
            input,
            count: StreamBound::Literal(1),
        }),
        Step::new("range", |input| AstNode::Range {
            input,
            start: StreamBound::Literal(1),
            end: StreamBound::Literal(3),
        }),
        Step::new("order", |input| AstNode::OrderBy {
            input,
            property: "age".into(),
            order: Order::Desc,
        }),
        Step::new("order by two", |input| AstNode::OrderByMultiple {
            input,
            orderings: vec![("age".into(), Order::Asc), ("tenant".into(), Order::Desc)],
        }),
        Step::new("bind", |input| AstNode::Bind {
            input,
            name: "row".into(),
        }),
        Step::new("as", |input| AstNode::As {
            input,
            name: "captured".into(),
        }),
        Step::new("store", |input| AstNode::Store {
            input,
            name: "captured".into(),
        }),
        Step::new("select", |input| AstNode::Select {
            input,
            name: "seen".into(),
        }),
        Step::new("inject", |input| AstNode::Inject {
            input: Some(input),
            variable: "seen".into(),
        }),
        Step::new("grep", |input| AstNode::GrepNodesWithin {
            input,
            label: "User".into(),
            property: "bio".into(),
            pattern: GrepPattern::Literal {
                text: PropertyInput::from("graph"),
                case_insensitive: false,
            },
        }),
        Step::new("text search", |input| AstNode::TextSearchNodesWithin {
            input,
            label: "User".into(),
            property: "bio".into(),
            tenant_value: None,
            query_text: PropertyInput::from("graph"),
            k: StreamBound::Literal(2),
        }),
        Step::new("vector search", |input| AstNode::VectorSearchNodesWithin {
            input,
            label: "User".into(),
            property: "embedding".into(),
            tenant_value: None,
            query_vector: PropertyInput::from(QUERY_VECTOR.to_vec()),
            k: StreamBound::Literal(2),
        }),
        Step::new("hybrid search", |input| AstNode::HybridSearchNodesWithin {
            input,
            label: "User".into(),
            tenant_value: None,
            vector: HybridVectorArm::new("embedding", QUERY_VECTOR.to_vec(), 2),
            text: HybridTextArm::new("bio", "graph", 2),
            rrf_k: RrfK::default(),
            limit: StreamBound::Literal(2),
        }),
        Step::new("edge grep", |input| AstNode::GrepEdgesWithin {
            input,
            label: "FOLLOWS".into(),
            property: "bio".into(),
            pattern: GrepPattern::Literal {
                text: PropertyInput::from("graph"),
                case_insensitive: false,
            },
        }),
        Step::new("edge text search", |input| AstNode::TextSearchEdgesWithin {
            input,
            label: "FOLLOWS".into(),
            property: "bio".into(),
            tenant_value: None,
            query_text: PropertyInput::from("graph"),
            k: StreamBound::Literal(2),
        }),
        Step::new("edge vector search", |input| {
            AstNode::VectorSearchEdgesWithin {
                input,
                label: "FOLLOWS".into(),
                property: "embedding".into(),
                tenant_value: None,
                query_vector: PropertyInput::from(QUERY_VECTOR.to_vec()),
                k: StreamBound::Literal(2),
            }
        }),
        Step::new("edge hybrid search", |input| {
            AstNode::HybridSearchEdgesWithin {
                input,
                label: "FOLLOWS".into(),
                tenant_value: None,
                vector: HybridVectorArm::new("embedding", QUERY_VECTOR.to_vec(), 2),
                text: HybridTextArm::new("bio", "graph", 2),
                rrf_k: RrfK::default(),
                limit: StreamBound::Literal(2),
            }
        }),
        Step::new("fold", |input| AstNode::Fold { input }),
        Step::new("unfold", |input| AstNode::Unfold { input }),
        Step::new("path", |input| AstNode::Path { input }),
        Step::new("simple path", |input| AstNode::SimplePath { input }),
        Step::new("sack", |input| AstNode::SackGet {
            input: Box::new(AstNode::SackAdd {
                input: Box::new(AstNode::WithSack {
                    input,
                    initial: 0_i64.into(),
                }),
                property: "age".into(),
            }),
        }),
    ]
}

/// Every step that ends a stream in a value or in projected rows.
fn terminals() -> Vec<Step> {
    vec![
        Step::new("rows", |input| *input),
        Step::new("count", |input| AstNode::Count { input }),
        Step::new("id", |input| AstNode::Id { input }),
        Step::new("exists", |input| AstNode::Exists { input }),
        Step::new("label", |input| AstNode::Label { input }),
        Step::new("values", |input| AstNode::Values {
            input,
            properties: vec!["age".into()],
        }),
        Step::new("value_map", |input| AstNode::ValueMap {
            input,
            properties: None,
        }),
        Step::new("project", |input| AstNode::Project {
            input,
            projections: vec![Projection::property("age", "years")],
        }),
        Step::new("project_bindings", |input| AstNode::ProjectBindings {
            input,
            projections: vec![BindingProjection::current("age", "years")],
            distinct: true,
        }),
        Step::new("edge_properties", |input| AstNode::EdgeProperties { input }),
        Step::new("group", |input| AstNode::Group {
            input,
            property: "status".into(),
        }),
        Step::new("group_count", |input| AstNode::GroupCount {
            input,
            property: "status".into(),
        }),
        Step::new("sum", |input| AstNode::AggregateBy {
            input,
            function: AggregateFunction::Sum,
            property: "age".into(),
        }),
        Step::new("max", |input| AstNode::AggregateBy {
            input,
            function: AggregateFunction::Max,
            property: "age".into(),
        }),
        Step::new("fold", |input| AstNode::Fold { input }),
    ]
}

/// Every write that consumes a stream.
fn writes() -> Vec<Step> {
    vec![
        Step::new("add_n", |input| AstNode::AddN {
            input: Some(input),
            label: "User".into(),
            properties: vec![("tenant".into(), PropertyInput::from("new"))],
        }),
        Step::new("add_e", |input| AstNode::AddE {
            input,
            label: "FOLLOWS".into(),
            to: NodeRef::Ids(vec![0]),
            properties: Vec::new(),
        }),
        Step::new("set_property", |input| AstNode::SetProperty {
            input,
            name: "status".into(),
            value: PropertyInput::from("changed"),
        }),
        Step::new("remove_property", |input| AstNode::RemoveProperty {
            input,
            name: "status".into(),
        }),
        Step::new("drop", |input| AstNode::Drop { input }),
        Step::new("drop_edge", |input| AstNode::DropEdge {
            input,
            to: NodeRef::Ids(vec![0]),
        }),
        Step::new("drop_edge_labeled", |input| AstNode::DropEdgeLabeled {
            input,
            to: NodeRef::Ids(vec![0]),
            label: "FOLLOWS".into(),
        }),
        Step::new("drop_edge_by_id", |input| AstNode::DropEdgeById {
            input: Some(input),
            edges: EdgeRef::Ids(vec![0]),
        }),
    ]
}

/// Every branch and repeat shape with `body` where a sub-traversal goes.
fn control_flow(body: &Step) -> Vec<Step> {
    let named = |control: &str| format!("{control}({})", body.name);
    let keep = || SubTraversal::new();
    let active = || Predicate::eq("status", "active");
    let repeat = |name: &str, config: RepeatConfig| {
        Step::new(named(name), move |input| AstNode::Repeat {
            input,
            config: config.clone(),
        })
    };
    let [union, coalesce, optional, then, otherwise] = std::array::from_fn(|_| body.body());
    vec![
        Step::new(named("union"), move |input| AstNode::Union {
            input,
            traversals: vec![union.clone(), keep()],
        }),
        Step::new(named("coalesce"), move |input| AstNode::Coalesce {
            input,
            traversals: vec![coalesce.clone(), keep()],
        }),
        Step::new(named("optional"), move |input| AstNode::Optional {
            input,
            traversal: optional.clone(),
        }),
        Step::new(named("choose"), move |input| AstNode::Choose {
            input,
            condition: active(),
            then_traversal: then.clone(),
            else_traversal: None,
        }),
        Step::new(named("choose else"), move |input| AstNode::Choose {
            input,
            condition: active(),
            then_traversal: keep(),
            else_traversal: Some(otherwise.clone()),
        }),
        repeat("repeat", RepeatConfig::new(body.body()).times(2)),
        repeat(
            "repeat until",
            RepeatConfig {
                until: Some(active()),
                emit: EmitBehavior::All,
                max_depth: 3,
                ..RepeatConfig::new(body.body())
            },
        ),
    ]
}

/// `first` with `next` applied to its result.
fn then(first: &Step, next: &Step) -> Step {
    let (inner, outer) = (Rc::clone(&first.apply), Rc::clone(&next.apply));
    Step {
        name: format!("{} | {}", first.name, next.name),
        apply: Rc::new(move |input| outer(inner(input))),
    }
}

/// Opens three users that follow each other, with an index of every family.
async fn open(database: &str) -> HelixDB {
    let db = HelixDB::open(HelixDbSource::InMemory {
        database: database.to_owned(),
    })
    .await
    .expect("empty source fixture opens");
    let properties = |index: i64| {
        vec![
            (
                "tenant",
                PropertyInput::from(["a", "b", "a"][index as usize]),
            ),
            ("status", PropertyInput::from("active")),
            ("age", PropertyInput::from(30 + index)),
            ("bio", PropertyInput::from("graph people")),
            (
                "embedding",
                PropertyInput::from(vec![1.0_f32, index as f32]),
            ),
        ]
    };
    let seed = (0..3).fold(batch::write_batch(), |write, index| {
        write.var_as(
            &format!("n{index}"),
            traversal::g().add_n("User", properties(index)),
        )
    });
    let seed = (0..3).fold(seed, |write, index| {
        write.var_as(
            &format!("e{index}"),
            traversal::g().n(NodeRef::var(format!("n{index}"))).add_e(
                "FOLLOWS",
                NodeRef::var(format!("n{}", (index + 1) % 3)),
                properties(index),
            ),
        )
    });
    db.query(QueryRequest::write(seed.returning(Vec::<String>::new())))
        .await
        .expect("empty source fixture commits");
    let dimension = NonZeroUsize::new(2).expect("two dimensions");
    let metric = VectorDistanceMetric::Euclidean;
    for create in [
        traversal::g().create_index_if_not_exists(IndexSpec::node_equality("User", "tenant")),
        traversal::g().create_index_if_not_exists(IndexSpec::edge_equality("FOLLOWS", "tenant")),
        traversal::g().create_index_if_not_exists(IndexSpec::node_range("User", "age")),
        traversal::g().create_index_if_not_exists(IndexSpec::edge_range("FOLLOWS", "age")),
        traversal::g().create_text_index_nodes("User", "bio", None::<&str>),
        traversal::g().create_text_index_edges("FOLLOWS", "bio", None::<&str>),
        traversal::g().create_vector_index_nodes(
            "User",
            "embedding",
            dimension,
            metric,
            None::<&str>,
        ),
        traversal::g().create_vector_index_edges(
            "FOLLOWS",
            "embedding",
            dimension,
            metric,
            None::<&str>,
        ),
    ] {
        let receipt = db
            .query(QueryRequest::write(
                batch::write_batch()
                    .var_as("operation", create)
                    .returning(["operation"]),
            ))
            .await
            .expect("empty source index is accepted");
        let Some(operation_id) = receipt["operation"]["operation_id"].as_str() else {
            panic!("accepted index has an operation ID: {receipt}");
        };
        super::await_index_operation_success(&db, operation_id, "empty source index").await;
    }
    db
}

fn named(name: &str, root: AstNode) -> BatchEntry {
    BatchEntry::Query(Box::new(NamedQuery {
        name: Some(name.to_owned()),
        root,
        condition: None,
    }))
}

/// `root` between the entries its steps read and those that read what it
/// captured, with the names to return.
fn entries(root: AstNode, mode: Mode) -> (Vec<BatchEntry>, Vec<String>) {
    let seen = traversal::g()
        .n_with_label("User")
        .limit(2_usize)
        .into_ast();
    let captures = serde_json::to_string(&root)
        .expect("pipeline serializes")
        .contains("captured");
    let result = named("result", root);
    let entries = [
        named("seen", seen),
        match mode {
            Mode::Entry | Mode::Unbound => result,
            Mode::ForEach => BatchEntry::ForEach {
                param: "items".into(),
                body: vec![result],
            },
        },
    ]
    .into_iter()
    .chain(captures.then(|| {
        named(
            "captured_rows",
            AstNode::Count {
                input: Box::new(AstNode::Inject {
                    input: None,
                    variable: "captured".into(),
                }),
            },
        )
    }))
    .collect();
    let returns = ["result"]
        .into_iter()
        .chain(captures.then_some("captured_rows"))
        .map(str::to_owned)
        .collect();
    (entries, returns)
}

fn parameters() -> [(&'static str, QueryValue); 2] {
    let tenant = || QueryValue::String("a".to_owned());
    [
        ("t", tenant()),
        (
            "items",
            QueryValue::Array(vec![QueryValue::Object(BTreeMap::from([(
                "t".to_owned(),
                tenant(),
            )]))]),
        ),
    ]
}

/// The response to one request. Error messages may name the operator that
/// noticed, which depends on the plan, so only the code of an error is kept.
async fn run(db: &HelixDB, request: QueryRequest) -> Result<serde_json::Value, QueryErrorCode> {
    let request = parameters()
        .into_iter()
        .fold(request, |request, (name, value)| {
            request.with_parameter_value(name, value)
        });
    db.query(request).await.map_err(|error| error.error_code())
}

/// The response to a read of `root`, as text so that every mode compares alike.
async fn read(db: &HelixDB, root: AstNode, mode: Mode) -> Result<String, QueryErrorCode> {
    let (entries, returns) = entries(root, mode);
    let read = ReadBatch::try_from_parts(entries, returns).expect("the pipeline only reads");
    match mode {
        Mode::Entry | Mode::ForEach => run(db, QueryRequest::read(read))
            .await
            .map(|response| response.to_string()),
        Mode::Unbound => {
            let unbound = db.planner_context(context::ParamBindings::default());
            let plan =
                planning::plan_read_batch(&read, &unbound).map_err(|error| error.error_code())?;
            db.execute(&plan, bound_tenant())
                .await
                .map(|result| format!("{:?}", result.returns))
                .map_err(|error| error.error_code())
        }
    }
}

fn bound_tenant() -> context::ParamBindings {
    context::ParamBindings::default().with_value(
        ir::NonEmptyString::new("t").expect("parameter name is non-empty"),
        PropertyValue::from("a"),
    )
}

/// Whether the plan of `root` alone starts from the planner's empty source.
fn plans_as_empty(db: &HelixDB, root: &AstNode) -> bool {
    let read = ReadBatch::try_from_parts(
        vec![named("result", root.clone())],
        vec!["result".to_owned()],
    )
    .expect("the source only reads");
    let plan = planning::plan_read_batch(&read, &db.planner_context(bound_tenant()))
        .expect("the source plans");
    let [exec::ExecStep {
        op: exec::ExecOp::Access { plan },
        ..
    }] = plan.steps()
    else {
        return false;
    };
    matches!(
        plan.as_ref(),
        exec::ExecAccessPlan::Node(exec::ExecNodeAccessPlan::Empty)
            | exec::ExecAccessPlan::Edge(exec::ExecEdgeAccessPlan::Empty)
    )
}

/// Asserts that every pipeline reads each known-empty source exactly as it
/// reads the filtered-out one.
async fn assert_reads_alike(db: &HelixDB, sources: &Sources, pipelines: &[Step], modes: &[Mode]) {
    for (name, source) in &sources.known_empty {
        assert!(plans_as_empty(db, source), "{name} is known to be empty");
    }
    assert!(!plans_as_empty(db, &sources.filtered_out));

    let mut differences = Vec::new();
    let mut answered = 0;
    for pipeline in pipelines {
        for mode in modes {
            let expected = read(db, (pipeline.apply)(sources.filtered_out.clone()), *mode).await;
            answered += usize::from(expected.is_ok());
            for (name, source) in &sources.known_empty {
                let actual = read(db, (pipeline.apply)(source.clone()), *mode).await;
                if actual != expected {
                    differences.push(format!(
                        "{name}, {mode:?}: {}: {actual:?}, not {expected:?}",
                        pipeline.name
                    ));
                }
            }
        }
    }
    assert!(
        differences.is_empty(),
        "{} differences:\n{}",
        differences.len(),
        differences.join("\n")
    );
    // Two sources that both reject everything would agree as well.
    assert!(
        answered * 10 >= pipelines.len() * modes.len() * 9,
        "only {answered} reads were answered"
    );
}

/// Every step and every control flow, each followed by the ways to read it.
fn single_steps() -> Vec<Step> {
    let steps = stream_steps();
    let terminals = terminals();
    steps
        .iter()
        .flat_map(|step| terminals[..3].iter().map(|end| then(step, end)))
        .chain(
            control_flow(&steps[0])
                .iter()
                .flat_map(|control| terminals.iter().map(|end| then(control, end))),
        )
        .collect()
}

/// Every step before, inside and after every control flow, and control flow
/// inside and after control flow.
fn combined_steps() -> Vec<Step> {
    let steps = stream_steps();
    let terminals = terminals();
    let [rows, count, id] = &terminals[..3] else {
        panic!("the first terminals are the rows, their count and their IDs");
    };
    let over_out = control_flow(&steps[0]);
    steps
        .iter()
        .flat_map(|step| {
            let inside = control_flow(step)
                .into_iter()
                .flat_map(|control| [then(&control, rows), then(&control, count)]);
            let around = over_out.iter().flat_map(|control| {
                let [after, before] = [then(control, step), then(step, control)];
                [
                    then(&after, count),
                    then(&after, id),
                    then(&before, count),
                    then(&before, id),
                ]
            });
            inside.chain(around).collect::<Vec<_>>()
        })
        .chain(over_out.iter().flat_map(|control| {
            let nested = control_flow(control);
            let next = over_out.iter().map(|next| then(control, next));
            nested
                .into_iter()
                .chain(next)
                .flat_map(|step| [then(&step, count), then(&step, id)])
                .collect::<Vec<_>>()
        }))
        .collect()
}

#[tokio::test]
async fn steps_read_a_known_empty_node_source_like_filtered_out_rows() {
    let db = open("production-empty-node-sources").await;
    let modes = [Mode::Entry, Mode::ForEach, Mode::Unbound];
    assert_reads_alike(&db, &nodes(), &single_steps(), &modes).await;
    db.close().await.expect("empty source fixture closes");
}

#[tokio::test]
async fn steps_read_a_known_empty_edge_source_like_filtered_out_rows() {
    let db = open("production-empty-edge-sources").await;
    let modes = [Mode::Entry, Mode::ForEach, Mode::Unbound];
    assert_reads_alike(&db, &edges(), &single_steps(), &modes).await;
    db.close().await.expect("empty source fixture closes");
}

#[tokio::test]
async fn combined_steps_read_a_known_empty_node_source_like_filtered_out_rows() {
    let db = open("production-empty-node-source-combinations").await;
    assert_reads_alike(&db, &nodes(), &combined_steps(), &[Mode::Entry]).await;
    db.close().await.expect("empty source fixture closes");
}

#[tokio::test]
async fn combined_steps_read_a_known_empty_edge_source_like_filtered_out_rows() {
    let db = open("production-empty-edge-source-combinations").await;
    assert_reads_alike(&db, &edges(), &combined_steps(), &[Mode::Entry]).await;
    db.close().await.expect("empty source fixture closes");
}

#[tokio::test]
async fn control_flow_over_a_known_empty_source_returns_only_what_its_bodies_read() {
    let db = open("production-empty-source-control-flow").await;
    let steps = stream_steps();
    let step = |name: &str| {
        steps
            .iter()
            .find(|step| step.name == name)
            .expect("the step is listed")
    };
    let terminals = terminals();
    let [_, count, id, exists, ..] = &terminals[..] else {
        panic!("the first terminals are the rows, their count, IDs and existence");
    };
    let response = |value: serde_json::Value| {
        Ok::<_, QueryErrorCode>(serde_json::json!({ "result": value }).to_string())
    };

    let sources = [nodes(), edges()].map(|sources| {
        sources
            .known_empty
            .into_iter()
            .chain([("filtered out", sources.filtered_out)])
    });
    for (name, source) in sources.into_iter().flatten() {
        let read = async |pipeline: &Step, end: &Step| {
            read(
                &db,
                (then(pipeline, end).apply)(source.clone()),
                Mode::Entry,
            )
            .await
        };
        for control in control_flow(step("out")) {
            let context = format!("{name}: {}", control.name);
            assert_eq!(
                read(&control, id).await,
                response([0_u64; 0].into()),
                "{context}"
            );
            assert_eq!(read(&control, count).await, response(0.into()), "{context}");
            assert_eq!(
                read(&control, exists).await,
                response(false.into()),
                "{context}"
            );
        }
        // A union, coalesce, optional or `then` body runs per matching row. The
        // `else` of a choose and a repeat body run over the empty stream.
        for (control, ids) in control_flow(step("select")).iter().zip([
            vec![],
            vec![],
            vec![],
            vec![],
            vec![0_u64, 1],
            vec![0, 1],
            vec![0, 1],
        ]) {
            let context = format!("{name}: {}", control.name);
            assert_eq!(
                read(control, count).await,
                response(ids.len().into()),
                "{context}"
            );
            assert_eq!(read(control, id).await, response(ids.into()), "{context}");
        }
    }
    db.close().await.expect("empty source fixture closes");
}

/// Everything stored, as one value.
async fn stored(db: &HelixDB) -> serde_json::Value {
    run(
        db,
        QueryRequest::read(
            batch::read_batch()
                .var_as(
                    "nodes",
                    traversal::g()
                        .n(NodeRef::all())
                        .value_map(None::<Vec<&str>>),
                )
                .var_as(
                    "edges",
                    traversal::g()
                        .e(EdgeRef::all())
                        .value_map(None::<Vec<&str>>),
                )
                .returning(["nodes", "edges"]),
        ),
    )
    .await
    .expect("the whole graph is read")
}

#[tokio::test]
async fn writes_after_a_known_empty_source_write_what_filtered_out_rows_write() {
    let db = open("production-empty-source-writes").await;
    let write = async |pipeline: &Step, source: &AstNode| {
        let (entries, returns) = entries((pipeline.apply)(source.clone()), Mode::Entry);
        run(&db, QueryRequest::write(WriteBatch { entries, returns })).await
    };
    let steps = stream_steps();
    let pipelines = writes()
        .iter()
        .flat_map(|write| {
            let over_out = control_flow(&steps[0]);
            over_out
                .iter()
                .map(|control| then(control, write))
                .chain(control_flow(write))
                .chain([write.clone()])
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    let before = stored(&db).await;
    let mut answered = 0;
    for sources in [nodes(), edges()] {
        for pipeline in &pipelines {
            let expected = write(pipeline, &sources.filtered_out).await;
            answered += usize::from(expected.is_ok());
            for (name, source) in &sources.known_empty {
                assert_eq!(
                    write(pipeline, source).await,
                    expected,
                    "{name}: {}",
                    pipeline.name
                );
            }
            assert_eq!(stored(&db).await, before, "{}", pipeline.name);
        }
    }
    assert!(
        answered * 10 >= pipelines.len() * 2 * 9,
        "only {answered} writes were answered"
    );

    // The `else` of a choose runs over the empty stream, so a write behind a
    // variable it reads must happen.
    let mark = |status: &'static str| {
        let select = steps
            .iter()
            .find(|step| step.name == "select")
            .expect("the step is listed");
        let set = Step::new("mark", move |input| AstNode::SetProperty {
            input,
            name: "status".into(),
            value: PropertyInput::from(status),
        });
        let [_, _, _, _, choose_else, ..] = &control_flow(&then(select, &set))[..] else {
            panic!("the fifth control flow is the choose with an else");
        };
        choose_else.clone()
    };
    for (name, source) in nodes().known_empty {
        for (status, marked) in [("marked", 2), ("active", 0)] {
            write(&mark(status), &source)
                .await
                .unwrap_or_else(|error| panic!("{name}: {error:?}"));
            let count = run(
                &db,
                QueryRequest::read(
                    batch::read_batch()
                        .var_as(
                            "marked",
                            traversal::g()
                                .n_with_label("User")
                                .where_(Predicate::eq("status", "marked"))
                                .count(),
                        )
                        .returning(["marked"]),
                ),
            )
            .await;
            assert_eq!(count, Ok(serde_json::json!({ "marked": marked })), "{name}");
        }
    }
    assert_eq!(stored(&db).await, before);
    db.close().await.expect("empty source fixture closes");
}
