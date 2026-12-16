//! Element-ID filters served by point reads.
//!
//! A conjunct `$id == v` or `$id IN [...]` names the only elements a filter
//! can accept, so a broad source (every element, or a label scan) becomes a
//! point read of exactly those IDs, batched into multi-gets. The read costs
//! one key per listed ID whatever the size of the graph or the label, where
//! the scan it replaces read every element (or decoded the whole label
//! bitmap) to evaluate the ID on each.
//!
//! A point read is not scoped to a label, so a label the source or the
//! predicate requires stays in the residual as `$label == L`, evaluated on
//! the record each point read returns; an ID of another label, a deleted
//! element or an ID that never existed is not returned.
//!
//! Only a list of at most [`ir::ElementIds::MAX_FILTER_POINT_READS`] items
//! (duplicates included) drives. A longer one may read far more than the
//! label holds or an index on another conjunct names, so the filter keeps
//! its scan or index plan, with the ID test in the residual. A list of more
//! than [`ir::ElementIds::MAX_POINT_READS_BESIDE_INDEX`] IDs also yields to
//! an index serving another conjunct; the caller orders the rewrites.

use std::collections::BTreeSet;

use helix_ast::expr::{CompareOp, Expr, Predicate};
use helix_ast::value::PropertyValue;

use super::super::labels::access_filter_label;
use super::contracts::PartialIndexFilterApplication;
use super::shared;
use crate::{analysis, ir, logical};

/// The broad source `access` driven by the element IDs a top-level conjunct
/// of `predicate` admits, with every other conjunct, and the label check,
/// as its residual; `None` when `access` is not broad, no conjunct is an ID
/// test with integer values, the narrowest one admits more than
/// [`ir::ElementIds::MAX_FILTER_POINT_READS`] IDs, or the source and
/// predicate labels differ.
///
/// When several conjuncts test the ID, the one admitting the fewest IDs
/// drives and the rest stay residual. A conjunct admitting no ID (an empty
/// list, or only negative values) yields the empty source.
pub(super) fn point_id_filter(
    access: &logical::AccessPath,
    predicate: &Predicate,
    predicate_label: &analysis::FeasibleLabelScope,
) -> Option<PartialIndexFilterApplication<logical::AccessPath>> {
    let source_label = match access {
        logical::AccessPath::Node(path) => match path.source().as_ref() {
            ir::NodeAccessPlan::AllScan => None,
            ir::NodeAccessPlan::LabelScan { label } => Some(label),
            _ => return None,
        },
        logical::AccessPath::Edge(path) => match path.source().as_ref() {
            ir::EdgeAccessPlan::AllScan => None,
            ir::EdgeAccessPlan::LabelScan { label } => Some(label),
            _ => return None,
        },
    };
    let label = access_filter_label(source_label, predicate_label);
    if source_label.is_some() && label.is_none() {
        return None;
    }
    let terms = shared::conjuncts(predicate);
    let (driver, ids) = terms
        .iter()
        .filter_map(|term| admitted_ids(term).map(|ids| (*term, ids)))
        .min_by_key(|(_, ids)| ids.len())
        .filter(|(_, ids)| ids.len() <= ir::ElementIds::MAX_FILTER_POINT_READS)?;
    let mut residual = terms
        .iter()
        .filter(|term| **term != driver)
        .map(|term| (*term).clone())
        .collect::<Vec<_>>();
    residual.extend(
        label
            .as_ref()
            .filter(|label| {
                !terms
                    .iter()
                    .any(|term| analysis::label_equality_atom(term) == Some(label.as_ref()))
            })
            .map(|label| Predicate::eq("$label", label.as_ref())),
    );
    let ids = ir::AtLeast::try_from_vec(ids.into_iter().collect())
        .map(|ids| ir::ElementIds::new(ids).expect("a set holds distinct IDs"));
    let source = match access {
        logical::AccessPath::Node(_) => logical::AccessPath::Node(logical::NodeAccessPath::new(
            ir::NodeAccessSourcePlan::from_unfiltered(
                ids.map_or(ir::NodeAccessPlan::Empty, |ids| {
                    ir::NodeAccessPlan::PointIds { ids }
                }),
            ),
        )),
        logical::AccessPath::Edge(_) => logical::AccessPath::Edge(logical::EdgeAccessPath::new(
            ir::EdgeAccessSourcePlan::from_unfiltered(
                ids.map_or(ir::EdgeAccessPlan::Empty, |ids| {
                    ir::EdgeAccessPlan::PointIds { ids }
                }),
            ),
        )),
    };
    // No element passes an empty source, so nothing is left to evaluate.
    let residual = if source.is_direct_empty() {
        None
    } else {
        shared::conjunction_plan(residual)
    };
    Some(PartialIndexFilterApplication::Rewritten { source, residual })
}

/// The IDs a conjunct `$id == v` or `$id IN [...]` (or `id() == v`) admits,
/// from integer constants: a negative integer admits none. `None` when the
/// conjunct is another test or a value is not an integer, such as a float
/// that query equality may equate with an ID, or an unbound parameter; and
/// for a list of more than [`ir::ElementIds::MAX_FILTER_POINT_READS`] items,
/// duplicates included, which no point read serves: its length is checked
/// before any item is read, so a million bound IDs add no planning work.
fn admitted_ids(predicate: &Predicate) -> Option<BTreeSet<u64>> {
    let is_id = |expr: &Expr| match expr {
        Expr::Id => true,
        Expr::Property(property) => property == "$id",
        _ => false,
    };
    // `Some(None)` is an integer no element ID equals. An ID evaluates
    // saturated to `i64::MAX`, which so equals every ID from `i64::MAX` up:
    // no point read names them all, so that value is not served.
    let id = |value: &PropertyValue| match value {
        PropertyValue::I64(i64::MAX) => None,
        PropertyValue::I64(id) => Some(u64::try_from(*id).ok()),
        _ => None,
    };
    let served = |len: usize| len <= ir::ElementIds::MAX_FILTER_POINT_READS;
    match predicate {
        Predicate::Eq { left, right }
        | Predicate::Compare {
            left,
            op: CompareOp::Eq,
            right,
        } => [(left, right), (right, left)]
            .into_iter()
            .find_map(|(target, value)| match value {
                Expr::Constant(value) if is_id(target) => id(value),
                _ => None,
            })
            .map(|id| id.into_iter().collect()),
        Predicate::IsIn {
            value,
            values: Expr::Constant(values),
        } if is_id(value) => match values {
            PropertyValue::I64Array(values) if served(values.len()) => values
                .iter()
                .map(|value| id(&PropertyValue::I64(*value)))
                .collect::<Option<Vec<_>>>()
                .map(|ids| ids.into_iter().flatten().collect()),
            PropertyValue::Array(values) if served(values.len()) => values
                .iter()
                .map(id)
                .collect::<Option<Vec<_>>>()
                .map(|ids| ids.into_iter().flatten().collect()),
            _ => None,
        },
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids(values: &[u64]) -> Option<BTreeSet<u64>> {
        Some(values.iter().copied().collect())
    }

    #[test]
    fn admitted_ids_read_integer_constants_of_id_tests_only() {
        let id_array = |values: Vec<i64>| Predicate::is_in("$id", PropertyValue::I64Array(values));
        for (predicate, expected) in [
            (Predicate::eq("$id", 5_i64), ids(&[5])),
            (Predicate::eq("$id", -1_i64), ids(&[])),
            (id_array(vec![3, 1, 3, -2]), ids(&[1, 3])),
            (id_array(Vec::new()), ids(&[])),
            (
                Predicate::is_in(
                    "$id",
                    PropertyValue::Array(vec![PropertyValue::I64(2), PropertyValue::I64(-4)]),
                ),
                ids(&[2]),
            ),
            (
                Predicate::Compare {
                    left: Expr::Constant(PropertyValue::I64(9)),
                    op: CompareOp::Eq,
                    right: Expr::Id,
                },
                ids(&[9]),
            ),
            (
                Predicate::Eq {
                    left: Expr::Id,
                    right: Expr::Constant(PropertyValue::I64(4)),
                },
                ids(&[4]),
            ),
            // Values query equality could equate with an ID, or that are only
            // known at runtime, keep the filter.
            (Predicate::eq("$id", 5.0_f64), None),
            (Predicate::eq("$id", "5"), None),
            (Predicate::eq_param("$id", "id"), None),
            (
                Predicate::is_in(
                    "$id",
                    PropertyValue::Array(vec![PropertyValue::I64(2), PropertyValue::Null]),
                ),
                None,
            ),
            (Predicate::is_in("$id", PropertyValue::I64(5)), None),
            // An ID saturates to `i64::MAX`, so that value equals every ID
            // from `i64::MAX` up: no point read names them all.
            (Predicate::eq("$id", i64::MAX), None),
            (id_array(vec![1, i64::MAX]), None),
            (
                Predicate::is_in(
                    "$id",
                    PropertyValue::Array(vec![PropertyValue::I64(i64::MAX)]),
                ),
                None,
            ),
            (
                Predicate::IsIn {
                    value: Expr::Property("$id".to_owned()),
                    values: Expr::Param("ids".to_owned()),
                },
                None,
            ),
            // A list longer than point reads serve is not read, even when
            // its distinct IDs would fit.
            (
                id_array(vec![1; ir::ElementIds::MAX_FILTER_POINT_READS + 1]),
                None,
            ),
            (
                Predicate::is_in(
                    "$id",
                    PropertyValue::Array(vec![
                        PropertyValue::I64(1);
                        ir::ElementIds::MAX_FILTER_POINT_READS + 1
                    ]),
                ),
                None,
            ),
            (
                id_array(vec![1; ir::ElementIds::MAX_FILTER_POINT_READS]),
                ids(&[1]),
            ),
            // Other comparisons and other properties are not ID tests.
            (Predicate::gt("$id", 5_i64), None),
            (Predicate::eq("id", 5_i64), None),
            (Predicate::not(Predicate::eq("$id", 5_i64)), None),
            (
                Predicate::or(vec![
                    Predicate::eq("$id", 1_i64),
                    Predicate::eq("$id", 2_i64),
                ]),
                None,
            ),
        ] {
            assert_eq!(admitted_ids(&predicate), expected, "{predicate:?}");
        }
    }
}
