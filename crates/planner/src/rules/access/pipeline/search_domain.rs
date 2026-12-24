//! Index-wide text search for a restricted text search over its index's
//! whole domain.
//!
//! A restricted text search ranks only the rows of its input stream that the
//! index holds, and keeps each input row as it is. When the input is an
//! access source that emits every element the searched partition can hold,
//! each once and with no row state, the restricted search returns exactly the
//! index-wide search of that partition: the same top `k` with the same
//! `$score`. The rewrite drops the source, so the search no longer reads
//! every element of the scope before ranking it.
//!
//! A source covers the searched partition when it is:
//!
//! - a full scan of the search's element kind;
//! - a label scan of the index's label;
//! - an equality lookup (or leading equality filter over a covering scan) on
//!   the index's label and tenant property, for a search scoped to the same
//!   tenant value. The lookup or filter returns every element whose tenant
//!   property equals the value, and the partition holds the elements whose
//!   tenant property is that exact value, so it contains the partition. Both
//!   must resolve to the same string, integer, boolean or datetime literal
//!   (including request parameters specialized to one of those literals): float
//!   equality can differ from the partition's exact value (`0.0` and `-0.0`,
//!   NaN), and null has no partition. An unbound parameter is never proven:
//!   bound to NaN, its lookup is empty while its partition need not be.
//!
//! A scan covers the partition only when the search reads one: a
//! tenant-scoped index searched without a tenant value keeps its restricted
//! search, which returns nothing for an empty scope where the index-wide
//! search rejects the request.
//!
//! The search must come first in its pipeline: an operator before it could
//! drop or repeat rows, or give them state the search would keep.
//!
//! Vector searches keep their scope. A restricted vector search ranks a scope
//! of at most 8,192 rows by an exact scan, which the index-wide graph walk
//! cannot match for recall, and the planner cannot tell a small scope from a
//! large one.
//!
//! The rewritten search is the restricted search's answer at either search
//! consistency, because the index-wide search returns only elements that
//! currently belong to the searched partition, which every covering source
//! contains:
//!
//! - a strong read (the default) overlays every queued write of the index,
//!   so the partition it ranks is the current one;
//! - an eventual read serves the entities the index worker has not
//!   published, beyond its overlay budget, as last published (see
//!   `SearchConsistency::Eventual`). The executor drops each hit whose
//!   element's current record is deleted or holds no document in the
//!   partition (its label, indexed text or tenant moved it out) and widens
//!   the search past the dropped hits, so it still returns `k` rows whenever
//!   `k` current matches rank, in the restricted search's order: score, then
//!   element ID. Past its suppression limit an eventual index-wide search
//!   overlays fewer queued writes than the restricted one, so an element
//!   still in the scope can rank by its published text where the restricted
//!   search ranks its queued text.
//!
//! The two differ only where the restricted search never ranks:
//!
//! - a strong read whose top rows are mostly superseded by committed queued
//!   writes returns retryable backpressure, as the direct search does;
//! - an empty scope no longer short-circuits to no rows: a query text, `k`
//!   or tenant value that fails to evaluate, or an index that is not
//!   searchable, fails as the direct search does.

use crate::{catalog, ir, logical};

/// The index-wide text search equal to running `op` over every row of
/// `access`, or `None` when `op` is not a text search or `access` might not
/// cover the searched partition.
pub(super) fn index_wide_search(
    access: &logical::AccessPath,
    op: &logical::StreamPipelineOp,
) -> Option<logical::AccessPath> {
    match (access, op) {
        (logical::AccessPath::Node(path), logical::StreamPipelineOp::TextSearch { plan }) => {
            let ir::RestrictedTextSearchPlan::Nodes {
                key,
                index,
                query_text,
                k,
            } = plan.as_ref()
            else {
                return None;
            };
            if !node_source_covers(path.source().as_ref(), &key.label, &index.tenant) {
                return None;
            }
            ir::NodeAccessSourcePlan::new(ir::NodeAccessPlan::TextSearch {
                key: key.clone(),
                index: index.clone(),
                query_text: query_text.clone(),
                k: k.clone(),
            })
            .map(|source| logical::AccessPath::Node(logical::NodeAccessPath::new(source)))
        }
        (logical::AccessPath::Edge(path), logical::StreamPipelineOp::TextSearch { plan }) => {
            let ir::RestrictedTextSearchPlan::Edges {
                key,
                index,
                query_text,
                k,
            } = plan.as_ref()
            else {
                return None;
            };
            if !edge_source_covers(path.source().as_ref(), &key.label, &index.tenant) {
                return None;
            }
            ir::EdgeAccessSourcePlan::new(ir::EdgeAccessPlan::TextSearch {
                key: key.clone(),
                index: index.clone(),
                query_text: query_text.clone(),
                k: k.clone(),
            })
            .map(|source| logical::AccessPath::Edge(logical::EdgeAccessPath::new(source)))
        }
        _ => None,
    }
}

/// The index-wide text search equal to filtering `access` by `predicate` and
/// then running `op`, or `None` when `op` is not a text search or the filtered
/// source might not cover the searched partition.
pub(super) fn index_wide_search_after_filter(
    access: &logical::AccessPath,
    predicate: &ir::PredicatePlan,
    op: &logical::StreamPipelineOp,
) -> Option<logical::AccessPath> {
    match (access, op) {
        (logical::AccessPath::Node(path), logical::StreamPipelineOp::TextSearch { plan }) => {
            let ir::RestrictedTextSearchPlan::Nodes {
                key,
                index,
                query_text,
                k,
            } = plan.as_ref()
            else {
                return None;
            };
            if !node_scan_covers_label(path.source().as_ref(), &key.label)
                || !filter_covers_tenant(predicate.predicate(), &index.tenant)
            {
                return None;
            }
            ir::NodeAccessSourcePlan::new(ir::NodeAccessPlan::TextSearch {
                key: key.clone(),
                index: index.clone(),
                query_text: query_text.clone(),
                k: k.clone(),
            })
            .map(|source| logical::AccessPath::Node(logical::NodeAccessPath::new(source)))
        }
        (logical::AccessPath::Edge(path), logical::StreamPipelineOp::TextSearch { plan }) => {
            let ir::RestrictedTextSearchPlan::Edges {
                key,
                index,
                query_text,
                k,
            } = plan.as_ref()
            else {
                return None;
            };
            if !edge_scan_covers_label(path.source().as_ref(), &key.label)
                || !filter_covers_tenant(predicate.predicate(), &index.tenant)
            {
                return None;
            }
            ir::EdgeAccessSourcePlan::new(ir::EdgeAccessPlan::TextSearch {
                key: key.clone(),
                index: index.clone(),
                query_text: query_text.clone(),
                k: k.clone(),
            })
            .map(|source| logical::AccessPath::Edge(logical::EdgeAccessPath::new(source)))
        }
        _ => None,
    }
}

fn node_scan_covers_label(source: &ir::NodeAccessPlan, label: &ir::NonEmptyString) -> bool {
    match source {
        ir::NodeAccessPlan::AllScan => true,
        ir::NodeAccessPlan::LabelScan { label: scanned } => scanned == label,
        _ => false,
    }
}

fn edge_scan_covers_label(source: &ir::EdgeAccessPlan, label: &ir::NonEmptyString) -> bool {
    match source {
        ir::EdgeAccessPlan::AllScan => true,
        ir::EdgeAccessPlan::LabelScan { label: scanned } => scanned == label,
        _ => false,
    }
}

fn filter_covers_tenant(
    predicate: &helix_ast::expr::Predicate,
    tenant: &ir::SearchTenantPlan,
) -> bool {
    let ir::SearchTenantPlan::ScopedValue {
        property,
        value: tenant_value,
    } = tenant
    else {
        return false;
    };
    let ir::PropertyInputPlan::Value(tenant_value) = tenant_value.value() else {
        return false;
    };
    if !is_exact_partition_literal(tenant_value) {
        return false;
    }
    let Some((filtered_property, filtered_value)) = sole_equality_literal(predicate) else {
        return false;
    };
    !filtered_property.starts_with('$')
        && filtered_property == property.as_ref()
        && filtered_value == tenant_value
}

fn sole_equality_literal(
    predicate: &helix_ast::expr::Predicate,
) -> Option<(&str, &helix_ast::value::PropertyValue)> {
    use helix_ast::expr::{CompareOp, Expr, Predicate};
    match predicate {
        Predicate::And { predicates } => match predicates.as_slice() {
            [single] => sole_equality_literal(single),
            _ => None,
        },
        Predicate::Eq { left, right }
        | Predicate::Compare {
            left,
            op: CompareOp::Eq,
            right,
        } => match (left, right) {
            (Expr::Property(property), Expr::Constant(value))
            | (Expr::Constant(value), Expr::Property(property)) => Some((property.as_str(), value)),
            _ => None,
        },
        _ => None,
    }
}

fn is_exact_partition_literal(value: &helix_ast::value::PropertyValue) -> bool {
    matches!(
        value,
        helix_ast::value::PropertyValue::String(_)
            | helix_ast::value::PropertyValue::I64(_)
            | helix_ast::value::PropertyValue::Bool(_)
            | helix_ast::value::PropertyValue::DateTime(_)
    )
}

/// Whether `source` emits every node of `label` in the searched partition.
fn node_source_covers(
    source: &ir::NodeAccessPlan,
    label: &ir::NonEmptyString,
    tenant: &ir::SearchTenantPlan,
) -> bool {
    match source {
        ir::NodeAccessPlan::AllScan => searches_one_partition(tenant),
        ir::NodeAccessPlan::LabelScan { label: scanned } => {
            scanned == label && searches_one_partition(tenant)
        }
        ir::NodeAccessPlan::EqualityIndex { key, value, .. } => {
            lookup_covers_tenant(key, value, label, tenant)
        }
        _ => false,
    }
}

/// Whether `source` emits every edge of `label` in the searched partition.
fn edge_source_covers(
    source: &ir::EdgeAccessPlan,
    label: &ir::NonEmptyString,
    tenant: &ir::SearchTenantPlan,
) -> bool {
    match source {
        ir::EdgeAccessPlan::AllScan => searches_one_partition(tenant),
        ir::EdgeAccessPlan::LabelScan { label: scanned } => {
            scanned == label && searches_one_partition(tenant)
        }
        ir::EdgeAccessPlan::EqualityIndex { key, value, .. } => {
            lookup_covers_tenant(key, value, label, tenant)
        }
        _ => false,
    }
}

/// Whether the search reads one partition: an unscoped index, or a scoped
/// one with its tenant value. A scoped index searched without a value is an
/// error the restricted search raises only for a non-empty scope, so that
/// shape keeps its restricted search.
fn searches_one_partition(tenant: &ir::SearchTenantPlan) -> bool {
    match tenant {
        ir::SearchTenantPlan::Unscoped | ir::SearchTenantPlan::ScopedValue { .. } => true,
        ir::SearchTenantPlan::Scoped { .. } => false,
    }
}

/// Whether the equality lookup `key = value` contains the tenant partition
/// the search reads (see the module docs for which values qualify).
fn lookup_covers_tenant(
    key: &catalog::ScopedPropertyKey,
    value: &ir::IndexValue,
    label: &ir::NonEmptyString,
    tenant: &ir::SearchTenantPlan,
) -> bool {
    let ir::SearchTenantPlan::ScopedValue {
        property,
        value: tenant_value,
    } = tenant
    else {
        return false;
    };
    if key.label != *label || key.property != *property {
        return false;
    }
    let (ir::IndexValue::Literal(literal), ir::PropertyInputPlan::Value(tenant_value)) =
        (value, tenant_value.value())
    else {
        return false;
    };
    is_exact_partition_literal(tenant_value) && literal.as_property_value() == tenant_value
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hybrid_search_over_a_covering_source_keeps_its_scope() {
        let label = || ir::NonEmptyString::new("Doc").unwrap();
        let one = || ir::SearchLimitPlan::Literal(std::num::NonZeroUsize::MIN);
        let plan = || ir::HybridSearchPlan::doc_for_tests(one(), one(), one());
        let nodes = |source| {
            logical::AccessPath::Node(logical::NodeAccessPath::new(
                ir::NodeAccessSourcePlan::new(source).unwrap(),
            ))
        };
        let edges = |source| {
            logical::AccessPath::Edge(logical::EdgeAccessPath::new(
                ir::EdgeAccessSourcePlan::new(source).unwrap(),
            ))
        };
        for (access, op) in [
            (
                nodes(ir::NodeAccessPlan::LabelScan { label: label() }),
                ir::RestrictedHybridSearchPlan::Nodes(plan()),
            ),
            (
                nodes(ir::NodeAccessPlan::AllScan),
                ir::RestrictedHybridSearchPlan::Nodes(plan()),
            ),
            (
                edges(ir::EdgeAccessPlan::LabelScan { label: label() }),
                ir::RestrictedHybridSearchPlan::Edges(plan()),
            ),
        ] {
            let op = logical::StreamPipelineOp::HybridSearch { plan: Box::new(op) };
            assert!(index_wide_search(&access, &op).is_none(), "{access:?}");
        }
    }
}
