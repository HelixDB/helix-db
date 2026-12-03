//! Native count lowering. A read that opens with one MATCH whose rows feed only
//! count aggregates is answered by the count program the native frontend
//! selects for the equivalent traversal: a label or edge-type bitmap
//! cardinality, an equality, unique or range index count, or an adjacency
//! count of the relationships each matched node has. The row executor would otherwise read every matched element
//! record, if only to confirm its label.
//!
//! # Contract
//!
//! [`lower`] lowers a query only when the native count equals the Cypher count
//! on every graph the native count program reads the same way:
//!
//! - The query reads, and opens with a non-OPTIONAL MATCH followed by a
//!   projection whose every item is a count and which has no DISTINCT, WHERE,
//!   ORDER BY, SKIP or LIMIT of its own. Later clauses see only the counts.
//! - The MATCH binds one node, two distinct nodes joined by one directed
//!   relationship of at most one type, or such a relationship between two
//!   unconstrained nodes. It names no path and constrains no relationship
//!   property.
//! - Every pattern property and WHERE conjunct tests stored properties of one
//!   node with an operator whose native truth is its Cypher truth on every
//!   stored value: `=` with a non-null scalar; `<`, `<=`, `>`, `>=` with a
//!   number, string or datetime; `IN` a list of such scalars (null members
//!   never make Cypher's `IN` true); `STARTS WITH`, `ENDS WITH` and `CONTAINS`
//!   with a string; `IS NULL` and `IS NOT NULL`; combined with AND and OR.
//!   Values are literals or bound parameters. NOT stays in row mode, since
//!   native two-valued negation keeps rows Cypher's null rejects.
//! - Every item is `count(*)`, `count(x)` of a matched element, which is never
//!   null, `count(DISTINCT x)` where every row binds a different `x`, or
//!   `count(n.key)` of a matched node, which counts the rows whose `key` is not
//!   null.
//! - The native program does not test a residual predicate on the records of
//!   its scan source. Row mode reads those records in batches, while the
//!   native residual count of this branch reads them one at a time.
//!
//! Like every native count, a lowered count trusts the label and index
//! bitmaps it reads instead of reading each counted element's record.
//!
//! ```
//! use helix_planner::{context, relational as r};
//! // MATCH (n:User) RETURN count(*) AS c, as the Cypher frontend resolves it.
//! let count = |optional| {
//!     let binding = |name: &str, kind, value_type| r::Binding {
//!         name: name.into(), kind, nullable: false, value_type,
//!     };
//!     let query = r::Query::new(
//!         vec![
//!             binding("n", r::BindingType::Node, r::ValueType::Node),
//!             binding("c", r::BindingType::Scalar, r::ValueType::Integer),
//!         ],
//!         vec![
//!             r::Operator::Match {
//!                 pattern: r::Pattern {
//!                     nodes: vec![r::NodePattern {
//!                         slot: r::Slot(0), label: Some("User".into()), properties: vec![],
//!                     }],
//!                     relationships: vec![],
//!                     paths: vec![],
//!                 },
//!                 optional,
//!                 predicate: None,
//!             },
//!             r::Operator::Project {
//!                 items: r::ProjectionProgram::new(vec![r::Projection {
//!                     slot: r::Slot(1),
//!                     expression: r::Expression::Aggregate {
//!                         function: r::Aggregate::Count, argument: None, distinct: false,
//!                     },
//!                 }])?,
//!                 distinct: false,
//!                 ordering: vec![],
//!                 predicate: None,
//!                 skip: None,
//!                 limit: None,
//!             },
//!         ],
//!         vec![("c".into(), r::Slot(1))],
//!     )?;
//!     r::plan(query, &context::PlannerContext::default())
//! };
//! // The label bitmap's cardinality answers the count.
//! assert!(count(false)?.native_counts().is_some());
//! // OPTIONAL MATCH counts one null row when nothing matches: row mode.
//! assert!(count(true)?.native_counts().is_none());
//! # Ok::<(), r::QueryError>(())
//! ```
use super::*;
use crate::{context, exec, ir, planning};
use helix_ast::expr::{Expr, Predicate};
use helix_ast::value::PropertyValue as P;
use std::collections::{BTreeMap, BTreeSet};

/// A validated native count program for a query's leading MATCH and count
/// projection: one returned count per projection item, in item order.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct NativeCounts {
    plan: exec::ExecutablePlan,
    returns: Vec<ir::NonEmptyString>,
}

impl NativeCounts {
    /// The native program. Every returned variable is a count.
    pub fn plan(&self) -> &exec::ExecutablePlan {
        &self.plan
    }

    /// The returned variable of each item of the query's second operator.
    pub fn returns(&self) -> &[ir::NonEmptyString] {
        &self.returns
    }
}

/// The native constraints of one matched node.
#[derive(Default)]
struct Node {
    label: Option<String>,
    predicates: Vec<Predicate>,
}

impl Node {
    /// A node of two different labels matches nothing; row mode answers that.
    fn label(&mut self, label: &str) -> Option<()> {
        match &self.label {
            Some(existing) if existing != label => None,
            Some(_) => Some(()),
            None => {
                self.label = Some(label.to_owned());
                Some(())
            }
        }
    }

    fn unconstrained(&self) -> bool {
        self.label.is_none() && self.predicates.is_empty()
    }
}

/// What every row of the MATCH binds.
enum Shape {
    /// One node.
    Node(Slot),
    /// One relationship walked from `anchor` to `target`.
    Expand {
        anchor: Slot,
        target: Slot,
        relationship: Slot,
        kind: Option<String>,
        outgoing: bool,
    },
    /// One relationship between two unconstrained nodes.
    Edges {
        relationship: Slot,
        kind: Option<String>,
    },
}

/// Lower the query's leading MATCH and count projection onto native counts,
/// or `None` when any part is outside the [module contract](self).
pub fn lower(query: &Query, ctx: &context::PlannerContext) -> Option<NativeCounts> {
    let [Operator::Match {
        pattern,
        optional: false,
        predicate,
    }, Operator::Project {
        items,
        distinct: false,
        ordering,
        predicate: None,
        skip: None,
        limit: None,
    }, rest @ ..] = query.operators()
    else {
        return None;
    };
    let outputs = items.iter().map(|item| item.slot).collect::<BTreeSet<_>>();
    if query.effect() != Effect::Read
        || !ordering.is_empty()
        || !pattern.paths.is_empty()
        || items.is_empty()
        || query.contracts()[2..]
            .iter()
            .any(|contract| !contract.input().slots().is_subset(&outputs))
        || (rest.is_empty()
            && query
                .returns()
                .iter()
                .any(|(_, slot)| !outputs.contains(slot)))
    {
        return None;
    }
    let mut nodes = BTreeMap::<Slot, Node>::new();
    for node in &pattern.nodes {
        let constraints = nodes.entry(node.slot).or_default();
        if let Some(label) = &node.label {
            constraints.label(label)?;
        }
        for (key, value) in &node.properties {
            constraints
                .predicates
                .push(comparison(Binary::Equal, key, value, ctx)?);
        }
    }
    if let Some(predicate) = predicate {
        let mut conjuncts = Vec::new();
        flatten_and(predicate.expression(), &mut conjuncts);
        for conjunct in conjuncts {
            if let Expression::HasLabel(slot, label) = conjunct {
                nodes.get_mut(slot)?.label(label)?;
                continue;
            }
            let [slot] = conjunct.slots().into_iter().collect::<Vec<_>>()[..] else {
                return None;
            };
            let translated = native_predicate(conjunct, slot, ctx)?;
            nodes.get_mut(&slot)?.predicates.push(translated);
        }
    }
    let shape = match pattern.relationships.as_slice() {
        [] => Shape::Node(pattern.single_node()?),
        [relationship] => {
            let kind = match relationship.types.as_slice() {
                [] => None,
                [kind] => Some(kind.clone()),
                _ => return None,
            };
            if !relationship.properties.is_empty() || relationship.from == relationship.to {
                return None;
            }
            let outgoing = match relationship.direction {
                Direction::Outgoing => true,
                Direction::Incoming => false,
                Direction::Undirected => return None,
            };
            let (from, to) = (&nodes[&relationship.from], &nodes[&relationship.to]);
            match (from.unconstrained(), to.unconstrained()) {
                (true, true) => Shape::Edges {
                    relationship: relationship.slot,
                    kind,
                },
                (false, true) | (false, false) => Shape::Expand {
                    anchor: relationship.from,
                    target: relationship.to,
                    relationship: relationship.slot,
                    kind,
                    outgoing,
                },
                (true, false) => Shape::Expand {
                    anchor: relationship.to,
                    target: relationship.from,
                    relationship: relationship.slot,
                    kind,
                    outgoing: !outgoing,
                },
            }
        }
        _ => return None,
    };
    let traversals = items
        .iter()
        .map(|item| {
            let Expression::Aggregate {
                function: Aggregate::Count,
                argument,
                distinct,
            } = &item.expression
            else {
                return None;
            };
            // The extra predicate a counted property adds to its node.
            let counted = match argument.as_deref() {
                None => None,
                Some(Expression::Slot(slot)) => {
                    // Every row binds a different node or relationship here.
                    let distinct_rows = match &shape {
                        Shape::Node(node) => node == slot,
                        Shape::Expand { relationship, .. } | Shape::Edges { relationship, .. } => {
                            relationship == slot
                        }
                    };
                    if !pattern.slots().contains(slot) || (*distinct && !distinct_rows) {
                        return None;
                    }
                    None
                }
                Some(Expression::Property(value, key)) if !distinct => {
                    let Expression::Slot(slot) = value.as_ref() else {
                        return None;
                    };
                    if !nodes.contains_key(slot) || key.starts_with('$') {
                        return None;
                    }
                    Some((*slot, Predicate::is_not_null(key.clone())))
                }
                Some(_) => return None,
            };
            traversal(&shape, &nodes, counted)
        })
        .collect::<Option<Vec<_>>>()?;
    let returns = (0..traversals.len())
        .map(|index| ir::NonEmptyString::new(format!("count{index}")).expect("nonempty name"))
        .collect::<Vec<_>>();
    let batch = returns
        .iter()
        .zip(traversals)
        .fold(
            helix_ast::batch::ReadBatch::new(),
            |batch, (name, count)| batch.var_as(name.as_ref(), count),
        )
        .returning(returns.iter().map(|name| name.as_ref().to_owned()));
    let plan = planning::plan_read_batch(&batch, ctx).ok()?;
    plan.steps()
        .iter()
        .all(|step| matches!(&step.op, exec::ExecOp::Count { plan } if served(plan)))
        .then_some(NativeCounts { plan, returns })
}

/// The native count traversal of one item; `counted` adds a predicate to a node.
fn traversal(
    shape: &Shape,
    nodes: &BTreeMap<Slot, Node>,
    counted: Option<(Slot, Predicate)>,
) -> Option<helix_ast::traversal::Traversal<helix_ast::traversal::Terminal>> {
    let g = helix_ast::traversal::g;
    let predicates = |slot: Slot| {
        let mut predicates = nodes[&slot].predicates.clone();
        predicates.extend(
            counted
                .iter()
                .filter(|(counted, _)| *counted == slot)
                .map(|(_, predicate)| predicate.clone()),
        );
        predicates
    };
    let filtered =
        |traversal: helix_ast::traversal::Traversal, slot: Slot| match &predicates(slot)[..] {
            [] => traversal,
            [predicate] => traversal.where_(predicate.clone()),
            predicates => traversal.where_(Predicate::and(predicates.to_vec())),
        };
    let source = |slot: Slot| {
        let source = match &nodes[&slot].label {
            Some(label) => g().n_with_label(label.clone()),
            None => g().n(helix_ast::graph::NodeRef::All),
        };
        filtered(source, slot)
    };
    Some(match shape {
        Shape::Node(slot) => source(*slot).count(),
        Shape::Expand {
            anchor,
            target,
            kind,
            outgoing,
            ..
        } => {
            // Native `out` and `in_` yield each neighbour once per parent;
            // Cypher matches every relationship, parallel ones included.
            let anchor = source(*anchor);
            let edges = if *outgoing {
                anchor.out_e(kind.clone())
            } else {
                anchor.in_e(kind.clone())
            };
            if nodes[target].unconstrained() && counted.is_none() {
                return Some(edges.count());
            }
            let reached = if *outgoing {
                edges.out_n()
            } else {
                edges.in_n()
            };
            let reached = match &nodes[target].label {
                Some(label) => reached.has_label(label.clone()),
                None => reached,
            };
            filtered(reached, *target).count()
        }
        Shape::Edges { kind, .. } => {
            // A counted property of an unconstrained endpoint needs its node.
            if counted.is_some() {
                return None;
            }
            match kind {
                Some(kind) => g().e_with_label(kind.clone()).count(),
                None => g().e(helix_ast::graph::EdgeRef::All).count(),
            }
        }
    })
}

fn flatten_and<'a>(expression: &'a Expression, out: &mut Vec<&'a Expression>) {
    match expression {
        Expression::Connective(Connective::And, operands) => {
            for operand in operands {
                flatten_and(operand, out);
            }
        }
        expression => out.push(expression),
    }
}

/// The native predicate whose truth on node `slot` equals the Cypher truth of
/// `expression` for every stored value, if there is one.
fn native_predicate(
    expression: &Expression,
    slot: Slot,
    ctx: &context::PlannerContext,
) -> Option<Predicate> {
    let key = |operand: &Expression| match operand {
        Expression::Property(value, key)
            if value.as_ref() == &Expression::Slot(slot) && !key.starts_with('$') =>
        {
            Some(key.clone())
        }
        _ => None,
    };
    match expression {
        // Cypher's three-valued AND and OR keep a row exactly when native
        // two-valued AND and OR of the same truths would.
        Expression::Connective(Connective::And, operands) => Some(Predicate::and(
            operands
                .iter()
                .map(|operand| native_predicate(operand, slot, ctx))
                .collect::<Option<_>>()?,
        )),
        Expression::Connective(Connective::Or, operands) => Some(Predicate::or(
            operands
                .iter()
                .map(|operand| native_predicate(operand, slot, ctx))
                .collect::<Option<_>>()?,
        )),
        Expression::Unary(Unary::IsNull, operand) => Some(Predicate::is_null(key(operand)?)),
        Expression::Unary(Unary::IsNotNull, operand) => Some(Predicate::is_not_null(key(operand)?)),
        Expression::Binary(Binary::In, value, list) => {
            let values = members(list, ctx)?;
            Some(Predicate::IsIn {
                value: Expr::prop(key(value)?),
                values: Expr::val(P::Array(values)),
            })
        }
        Expression::Binary(operator, left, right) => match (key(left), key(right)) {
            (Some(key), None) => comparison(*operator, &key, right, ctx),
            (None, Some(key)) => {
                let mirrored = match operator {
                    Binary::Equal => Binary::Equal,
                    Binary::Less => Binary::Greater,
                    Binary::LessEqual => Binary::GreaterEqual,
                    Binary::Greater => Binary::Less,
                    Binary::GreaterEqual => Binary::LessEqual,
                    _ => return None,
                };
                comparison(mirrored, &key, left, ctx)
            }
            _ => None,
        },
        _ => None,
    }
}

/// `key <operator> value`, where `value` is a literal or bound parameter.
fn comparison(
    operator: Binary,
    key: &str,
    value: &Expression,
    ctx: &context::PlannerContext,
) -> Option<Predicate> {
    if key.starts_with('$') {
        return None;
    }
    let value = scalar(value, ctx)?;
    let (left, right) = (Expr::prop(key), Expr::val(value.clone()));
    let ordered = matches!(value, P::I64(_) | P::F64(_) | P::String(_) | P::DateTime(_));
    Some(match operator {
        Binary::Equal => Predicate::Eq { left, right },
        Binary::Less if ordered => Predicate::Lt { left, right },
        Binary::LessEqual if ordered => Predicate::Lte { left, right },
        Binary::Greater if ordered => Predicate::Gt { left, right },
        Binary::GreaterEqual if ordered => Predicate::Gte { left, right },
        Binary::StartsWith | Binary::EndsWith | Binary::Contains => {
            let P::String(text) = value else {
                return None;
            };
            let (value, text) = (left, Expr::val(text));
            match operator {
                Binary::StartsWith => Predicate::StartsWith {
                    value,
                    prefix: text,
                },
                Binary::EndsWith => Predicate::EndsWith {
                    value,
                    suffix: text,
                },
                _ => Predicate::Contains {
                    value,
                    substring: text,
                },
            }
        }
        _ => return None,
    })
}

/// A non-null scalar literal or bound parameter on whose comparisons native
/// and Cypher agree.
fn scalar(value: &Expression, ctx: &context::PlannerContext) -> Option<P> {
    match value {
        Expression::Literal(value) => literal(value),
        Expression::Parameter(name) => admit(parameter(name, ctx)?.clone()),
        _ => None,
    }
}

fn parameter<'a>(name: &str, ctx: &'a context::PlannerContext) -> Option<&'a P> {
    ctx.params
        .values
        .get(&ir::NonEmptyString::new(name.to_owned())?)
}

fn literal(value: &Value) -> Option<P> {
    match value {
        Value::Boolean(value) => admit(P::Bool(*value)),
        Value::Integer(value) => admit(P::I64(*value)),
        Value::Float(value) => admit(P::F64(*value)),
        Value::String(value) => admit(P::String(value.clone())),
        Value::DateTime(millis) => admit(P::DateTime(*millis)),
        Value::Null | Value::List(_) | Value::Map(_) | Value::Entity(_) | Value::Path(_) => None,
    }
}

/// NaN, null and collections are left to row mode.
fn admit(value: P) -> Option<P> {
    match value {
        P::F64(value) if value.is_nan() => None,
        P::F32(value) if value.is_nan() => None,
        P::F32(value) => Some(P::F64(f64::from(value))),
        value @ (P::Bool(_) | P::I64(_) | P::F64(_) | P::String(_) | P::DateTime(_)) => Some(value),
        P::Null
        | P::Bytes(_)
        | P::I64Array(_)
        | P::F64Array(_)
        | P::F32Array(_)
        | P::StringArray(_)
        | P::Array(_)
        | P::Object(_) => None,
    }
}

/// The non-null members of an `IN` list. A null member never makes Cypher's
/// `IN` true, so dropping it keeps the same rows.
fn members(list: &Expression, ctx: &context::PlannerContext) -> Option<Vec<P>> {
    let members = match list {
        Expression::Literal(Value::List(values)) => values
            .iter()
            .filter(|value| **value != Value::Null)
            .map(literal)
            .collect::<Option<Vec<_>>>()?,
        Expression::List(items) => items
            .iter()
            .filter(|item| **item != Expression::Literal(Value::Null))
            .map(|item| scalar(item, ctx))
            .collect::<Option<Vec<_>>>()?,
        Expression::Parameter(name) => match parameter(name, ctx)? {
            P::Array(values) => values
                .iter()
                .filter(|value| **value != P::Null)
                .map(|value| admit(value.clone()))
                .collect::<Option<Vec<_>>>()?,
            P::StringArray(values) => values.iter().cloned().map(P::String).collect(),
            P::I64Array(values) => values.iter().copied().map(P::I64).collect(),
            _ => return None,
        },
        _ => return None,
    };
    Some(members)
}

/// Whether a native count avoids testing a residual predicate on the records
/// of its scan source.
fn served(plan: &exec::ExecCountPlan) -> bool {
    use exec::ExecCountPlan as C;
    match plan {
        C::NodeAuthoritativeScan(_) | C::EdgeAuthoritativeScan(_) => false,
        C::Stream(stream) => cursor_served(&stream.cursor),
        C::Constant(_)
        | C::NodeBitmap(_)
        | C::EdgeBitmap(_)
        | C::NodeUnique(_)
        | C::NodeRange(_)
        | C::EdgeRange(_)
        | C::NodePointReads { .. }
        | C::EdgePointReads { .. }
        | C::NodeRuntimeInput { .. }
        | C::EdgeRuntimeInput { .. }
        | C::RuntimeInput { .. }
        | C::NodeFullScan { .. }
        | C::EdgeFullScan { .. }
        | C::NodeLabelBitmap { .. }
        | C::EdgeLabelBitmap { .. }
        | C::NodeVectorSearch(_)
        | C::EdgeVectorSearch(_)
        | C::NodeTextSearch(_)
        | C::EdgeTextSearch(_)
        | C::NodeDynamicEquality(_)
        | C::EdgeDynamicEquality(_)
        | C::NodeDynamicMembership(_)
        | C::EdgeDynamicMembership(_)
        | C::InputRows { .. }
        | C::InputScalars { .. } => true,
    }
}

fn cursor_served(cursor: &exec::ExecCountCursorPlan) -> bool {
    use exec::ExecCountCursorPlan as C;
    // Whether the cursor's rows come from an expansion, whose residual
    // predicates the native count already tests on few enough records.
    fn expanded(cursor: &C) -> bool {
        match cursor {
            C::Expand { .. } => true,
            C::Filter { input, .. }
            | C::IndexMembership { input, .. }
            | C::Grep { input, .. }
            | C::Window { input, .. }
            | C::Order { input, .. }
            | C::VectorSearch { input, .. }
            | C::TextSearch { input, .. }
            | C::Variable { input, .. }
            | C::Distinct { input, .. } => expanded(input),
            C::EmptyRows
            | C::InputRows
            | C::NodeBitmap(_)
            | C::EdgeBitmap(_)
            | C::NodeUnique { .. }
            | C::NodeUniqueBatch { .. }
            | C::NodeRange(_)
            | C::EdgeRange(_)
            | C::NodeAuthoritativeScan(_)
            | C::EdgeAuthoritativeScan(_)
            | C::NodePointReads(_)
            | C::EdgePointReads(_)
            | C::NodeRuntimeInput(_)
            | C::EdgeRuntimeInput(_)
            | C::RuntimeInput(_)
            | C::NodeFullScan
            | C::EdgeFullScan
            | C::NodeLabelBitmap(_)
            | C::EdgeLabelBitmap(_)
            | C::NodeVectorSearch { .. }
            | C::EdgeVectorSearch { .. }
            | C::NodeTextSearch { .. }
            | C::EdgeTextSearch { .. }
            | C::NodeDynamicEquality { .. }
            | C::EdgeDynamicEquality { .. }
            | C::NodeDynamicMembership { .. }
            | C::EdgeDynamicMembership { .. }
            | C::Union { .. }
            | C::Intersect { .. } => false,
        }
    }
    match cursor {
        C::NodeAuthoritativeScan(_) | C::EdgeAuthoritativeScan(_) => false,
        C::Filter { input, .. } | C::Grep { input, .. } => expanded(input) && cursor_served(input),
        C::IndexMembership { input, plan } => {
            (plan.residual.is_none() || expanded(input)) && cursor_served(input)
        }
        C::Union { driver, rest } | C::Intersect { driver, rest } => {
            cursor_served(driver) && rest.iter().all(cursor_served)
        }
        C::Window { input, .. }
        | C::Order { input, .. }
        | C::Expand { input, .. }
        | C::VectorSearch { input, .. }
        | C::TextSearch { input, .. }
        | C::Variable { input, .. }
        | C::Distinct { input, .. } => cursor_served(input),
        C::EmptyRows
        | C::InputRows
        | C::NodeBitmap(_)
        | C::EdgeBitmap(_)
        | C::NodeUnique { .. }
        | C::NodeUniqueBatch { .. }
        | C::NodeRange(_)
        | C::EdgeRange(_)
        | C::NodePointReads(_)
        | C::EdgePointReads(_)
        | C::NodeRuntimeInput(_)
        | C::EdgeRuntimeInput(_)
        | C::RuntimeInput(_)
        | C::NodeFullScan
        | C::EdgeFullScan
        | C::NodeLabelBitmap(_)
        | C::EdgeLabelBitmap(_)
        | C::NodeVectorSearch { .. }
        | C::EdgeVectorSearch { .. }
        | C::NodeTextSearch { .. }
        | C::EdgeTextSearch { .. }
        | C::NodeDynamicEquality { .. }
        | C::EdgeDynamicEquality { .. }
        | C::NodeDynamicMembership { .. }
        | C::EdgeDynamicMembership { .. } => true,
    }
}
