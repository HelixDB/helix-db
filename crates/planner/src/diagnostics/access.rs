use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use super::PredicatePropertySet;
use crate::{catalog, exec, ir};

/// Selected physical access strategy for one node or edge source.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccessStrategy {
    /// Scans every element of the graph family.
    AllScan,
    /// Scans every element carrying one label.
    LabelScan,
    /// Looks up explicit element IDs or prefix keys directly.
    PointLookup,
    /// Reads one non-unique equality index (single value or membership).
    EqualityIndex,
    /// Reads one unique equality index as verified single-owner lookups.
    UniqueEqualityIndex,
    /// Scans one ordered range index.
    RangeIndex,
    /// Intersects multiple index sets.
    IndexIntersection,
    /// Unions multiple index sets.
    IndexUnion,
    /// Scans authoritative rows when a secondary index cannot answer the predicate (such as null equality).
    AuthoritativeScan,
    /// Prefilters candidates through a substring index with authoritative verification.
    SubstringIndex,
    /// Ranks candidates through a vector index.
    VectorSearch,
    /// Ranks candidates through a full-text index.
    TextSearch,
    /// Fuses vector and full-text index rankings with reciprocal rank fusion.
    HybridSearch,
    /// Fuses vector and full-text index rankings restricted to the current input stream.
    RestrictedHybridSearch,
    /// Proven empty source.
    Empty,
}

impl AccessStrategy {
    /// Whether this strategy reads an index rather than scanning the label or graph.
    ///
    /// ```
    /// use helix_planner::diagnostics::AccessStrategy;
    ///
    /// assert!(AccessStrategy::EqualityIndex.uses_index());
    /// assert!(AccessStrategy::UniqueEqualityIndex.uses_index());
    /// assert!(AccessStrategy::HybridSearch.uses_index());
    /// assert!(AccessStrategy::RestrictedHybridSearch.uses_index());
    /// assert!(!AccessStrategy::LabelScan.uses_index());
    /// assert!(!AccessStrategy::AllScan.uses_index());
    /// ```
    pub const fn uses_index(self) -> bool {
        match self {
            Self::EqualityIndex
            | Self::UniqueEqualityIndex
            | Self::RangeIndex
            | Self::IndexIntersection
            | Self::IndexUnion
            | Self::SubstringIndex
            | Self::VectorSearch
            | Self::TextSearch
            | Self::HybridSearch
            | Self::RestrictedHybridSearch => true,
            Self::AllScan
            | Self::LabelScan
            | Self::PointLookup
            | Self::AuthoritativeScan
            | Self::Empty => false,
        }
    }
}

/// One catalog index selected to serve an access source.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SelectedIndex {
    /// Equality index on one property, recording whether it enforces uniqueness.
    Equality {
        /// Indexed property name.
        property: ir::NonEmptyString,
        /// Whether the selected equality index is unique.
        unique: bool,
    },
    /// Ordered range index on one property.
    Range {
        /// Indexed property name.
        property: ir::NonEmptyString,
    },
    /// Substring trigram index on one property.
    Substring {
        /// Indexed property name.
        property: ir::NonEmptyString,
    },
    /// Vector similarity index on one property.
    Vector {
        /// Indexed property name.
        property: ir::NonEmptyString,
    },
    /// Full-text search index on one property.
    Text {
        /// Indexed property name.
        property: ir::NonEmptyString,
    },
}

/// Selected access choice and residual predicates for one graph source.
///
/// Every field is value-free: predicate literals, parameter values, parameter
/// names, and internal index identifiers are omitted or redacted to `?`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccessDiagnostic {
    /// Node or edge source family.
    pub element: catalog::ElementKind,
    /// Label scope when the selected access is scoped to one label.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<ir::NonEmptyString>,
    /// Selected access strategy.
    pub strategy: AccessStrategy,
    /// Whether a positive read bound is pushed into this access.
    pub bounded: bool,
    /// Distinct catalog indexes selected for this access, in deterministic order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub indexes: Vec<SelectedIndex>,
    /// Value-free residual predicate conjuncts evaluated per candidate row.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub residual_predicates: Vec<String>,
    /// Sorted, duplicate-free property names referenced by residual predicates.
    #[serde(default, skip_serializing_if = "PredicatePropertySet::is_empty")]
    pub residual_properties: PredicatePropertySet,
}

impl AccessDiagnostic {
    /// Whether this selected access reads an index instead of scanning.
    pub const fn uses_index(&self) -> bool {
        self.strategy.uses_index()
    }
}

pub(super) fn collect_redacted_conjuncts(
    predicate: &helix_ast::expr::Predicate,
    output: &mut Vec<String>,
) {
    match predicate {
        helix_ast::expr::Predicate::And { predicates } => predicates
            .iter()
            .for_each(|predicate| collect_redacted_conjuncts(predicate, output)),
        predicate => output.push(redact_predicate(predicate)),
    }
}

pub(super) fn redact_predicate(predicate: &helix_ast::expr::Predicate) -> String {
    use helix_ast::expr::{CompareOp, Predicate};

    match predicate {
        Predicate::Eq { left, right } => format!("{} = {}", redact_expr(left), redact_expr(right)),
        Predicate::Neq { left, right } => {
            format!("{} != {}", redact_expr(left), redact_expr(right))
        }
        Predicate::Gt { left, right } => format!("{} > {}", redact_expr(left), redact_expr(right)),
        Predicate::Gte { left, right } => {
            format!("{} >= {}", redact_expr(left), redact_expr(right))
        }
        Predicate::Lt { left, right } => format!("{} < {}", redact_expr(left), redact_expr(right)),
        Predicate::Lte { left, right } => {
            format!("{} <= {}", redact_expr(left), redact_expr(right))
        }
        Predicate::Between { value, min, max } => format!(
            "{} BETWEEN {} AND {}",
            redact_expr(value),
            redact_expr(min),
            redact_expr(max),
        ),
        Predicate::HasKey { property } => format!("HAS KEY({property})"),
        Predicate::IsNull { property } => format!("{property} IS NULL"),
        Predicate::IsNotNull { property } => format!("{property} IS NOT NULL"),
        Predicate::StartsWith { value, prefix } => {
            format!("{} STARTS WITH {}", redact_expr(value), redact_expr(prefix))
        }
        Predicate::EndsWith { value, suffix } => {
            format!("{} ENDS WITH {}", redact_expr(value), redact_expr(suffix))
        }
        Predicate::Contains { value, substring } => {
            format!("{} CONTAINS {}", redact_expr(value), redact_expr(substring))
        }
        Predicate::Matches { value, pattern } => {
            let kind = match pattern {
                helix_ast::grep::GrepPattern::Literal { .. } => "MATCHES ?",
                helix_ast::grep::GrepPattern::Regex { .. } => "MATCHES REGEX ?",
            };
            format!("{} {kind}", redact_expr(value))
        }
        Predicate::IsIn { value, values } => {
            format!("{} IN ({})", redact_expr(value), redact_expr(values))
        }
        Predicate::And { predicates } => format!(
            "({})",
            predicates
                .iter()
                .map(redact_predicate)
                .collect::<Vec<_>>()
                .join(" AND ")
        ),
        Predicate::Or { predicates } => format!(
            "({})",
            predicates
                .iter()
                .map(redact_predicate)
                .collect::<Vec<_>>()
                .join(" OR ")
        ),
        Predicate::Not { predicate } => format!("NOT ({})", redact_predicate(predicate)),
        Predicate::Compare { left, op, right } => {
            let symbol = match op {
                CompareOp::Eq => "=",
                CompareOp::Neq => "!=",
                CompareOp::Gt => ">",
                CompareOp::Gte => ">=",
                CompareOp::Lt => "<",
                CompareOp::Lte => "<=",
            };
            format!("{} {symbol} {}", redact_expr(left), redact_expr(right))
        }
    }
}

fn redact_expr(expr: &helix_ast::expr::Expr) -> String {
    use helix_ast::expr::Expr;

    match expr {
        Expr::Property(property) => property.clone(),
        Expr::Id => "$id".to_owned(),
        Expr::Timestamp => "$timestamp".to_owned(),
        Expr::DateTimeNow => "$now".to_owned(),
        Expr::Constant(_) | Expr::Param(_) => "?".to_owned(),
        Expr::Add { left, right } => format!("({} + {})", redact_expr(left), redact_expr(right)),
        Expr::Sub { left, right } => format!("({} - {})", redact_expr(left), redact_expr(right)),
        Expr::Mul { left, right } => format!("({} * {})", redact_expr(left), redact_expr(right)),
        Expr::Div { left, right } => format!("({} / {})", redact_expr(left), redact_expr(right)),
        Expr::Mod { left, right } => format!("({} % {})", redact_expr(left), redact_expr(right)),
        Expr::Neg { expr } => format!("(-{})", redact_expr(expr)),
        Expr::Case {
            when_then,
            else_expr,
        } => {
            let branches = when_then
                .iter()
                .map(|branch| {
                    format!(
                        "WHEN {} THEN {}",
                        redact_predicate(&branch.when),
                        redact_expr(&branch.then)
                    )
                })
                .collect::<Vec<_>>()
                .join(" ");
            match else_expr {
                Some(else_expr) => format!("CASE {branches} ELSE {} END", redact_expr(else_expr)),
                None => format!("CASE {branches} END"),
            }
        }
    }
}

pub(super) fn push_residual_predicate(
    predicates: &mut Vec<String>,
    properties: &mut BTreeSet<ir::NonEmptyString>,
    predicate: &helix_ast::expr::Predicate,
) {
    collect_redacted_conjuncts(predicate, predicates);
    super::analyze::collect_predicate_properties(predicate, properties);
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct AccessSite {
    element: catalog::ElementKind,
    label: Option<ir::NonEmptyString>,
    strategy: AccessStrategy,
    bounded: bool,
    indexes: BTreeSet<SelectedIndex>,
    residual_predicates: Vec<String>,
    residual_properties: BTreeSet<ir::NonEmptyString>,
}

impl AccessSite {
    fn new(
        element: catalog::ElementKind,
        label: Option<ir::NonEmptyString>,
        strategy: AccessStrategy,
        bounded: bool,
    ) -> Self {
        Self {
            element,
            label,
            strategy,
            bounded,
            indexes: BTreeSet::new(),
            residual_predicates: Vec::new(),
            residual_properties: BTreeSet::new(),
        }
    }

    pub(super) fn push_residual(&mut self, predicate: &helix_ast::expr::Predicate) {
        push_residual_predicate(
            &mut self.residual_predicates,
            &mut self.residual_properties,
            predicate,
        );
    }

    pub(super) fn finish(self) -> AccessDiagnostic {
        AccessDiagnostic {
            element: self.element,
            label: self.label,
            strategy: self.strategy,
            bounded: self.bounded,
            indexes: self.indexes.into_iter().collect(),
            residual_predicates: self.residual_predicates,
            residual_properties: PredicatePropertySet::new(self.residual_properties),
        }
    }
}

pub(super) fn point_lookup(element: catalog::ElementKind, bounded: bool) -> AccessSite {
    AccessSite::new(element, None, AccessStrategy::PointLookup, bounded)
}

pub(super) fn from_exec_op(op: &exec::ExecOp) -> Vec<AccessSite> {
    match op {
        exec::ExecOp::Access { plan } => vec![from_exec_access(plan, false)],
        exec::ExecOp::KvRead(read) => vec![from_kv_read(read)],
        exec::ExecOp::Count { plan } => from_count_plan(plan),
        exec::ExecOp::HybridSearch { plan } => {
            let (element, hybrid) = match plan.as_ref() {
                ir::RestrictedHybridSearchPlan::Nodes(plan) => (catalog::ElementKind::Node, plan),
                ir::RestrictedHybridSearchPlan::Edges(plan) => (catalog::ElementKind::Edge, plan),
            };
            vec![from_hybrid_search(
                element,
                hybrid,
                AccessStrategy::RestrictedHybridSearch,
                false,
            )]
        }
        exec::ExecOp::Expand { .. }
        | exec::ExecOp::VectorSearch { .. }
        | exec::ExecOp::TextSearch { .. }
        | exec::ExecOp::Filter { .. }
        | exec::ExecOp::Grep { .. }
        | exec::ExecOp::IndexMembership { .. }
        | exec::ExecOp::Limit { .. }
        | exec::ExecOp::Skip { .. }
        | exec::ExecOp::Range { .. }
        | exec::ExecOp::Distinct
        | exec::ExecOp::Order { .. }
        | exec::ExecOp::Project { .. }
        | exec::ExecOp::Aggregate { .. }
        | exec::ExecOp::Variable { .. }
        | exec::ExecOp::Branch { .. }
        | exec::ExecOp::Repeat { .. }
        | exec::ExecOp::ShortestPath { .. }
        | exec::ExecOp::Mutation { .. }
        | exec::ExecOp::IndexDdl { .. }
        | exec::ExecOp::Merge { .. }
        | exec::ExecOp::Reserved { .. }
        | exec::ExecOp::ForEach { .. }
        | exec::ExecOp::Barrier { .. }
        | exec::ExecOp::Noop => Vec::new(),
    }
}

fn from_exec_access(access: &exec::ExecAccessPlan, bounded: bool) -> AccessSite {
    match access {
        exec::ExecAccessPlan::Limited(limited) => from_exec_access(limited.source(), true),
        exec::ExecAccessPlan::Node(plan) => from_node_access(plan, bounded),
        exec::ExecAccessPlan::Edge(plan) => from_edge_access(plan, bounded),
    }
}

fn from_node_access(plan: &exec::ExecNodeAccessPlan, bounded: bool) -> AccessSite {
    match plan {
        exec::ExecNodeAccessPlan::Empty => AccessSite::new(
            catalog::ElementKind::Node,
            None,
            AccessStrategy::Empty,
            bounded,
        ),
        exec::ExecNodeAccessPlan::FromParam { .. } | exec::ExecNodeAccessPlan::FromVar { .. } => {
            AccessSite::new(
                catalog::ElementKind::Node,
                None,
                AccessStrategy::PointLookup,
                bounded,
            )
        }
        exec::ExecNodeAccessPlan::AllScan => AccessSite::new(
            catalog::ElementKind::Node,
            None,
            AccessStrategy::AllScan,
            bounded,
        ),
        exec::ExecNodeAccessPlan::LabelScan { label } => AccessSite::new(
            catalog::ElementKind::Node,
            Some(label.clone()),
            AccessStrategy::LabelScan,
            bounded,
        ),
        exec::ExecNodeAccessPlan::Bitmap { bitmap } => from_node_bitmap(bitmap, bounded),
        exec::ExecNodeAccessPlan::Unique { lookup, .. } => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Node,
                Some(lookup.key.label.clone()),
                AccessStrategy::UniqueEqualityIndex,
                bounded,
            );
            site.indexes.insert(SelectedIndex::Equality {
                property: lookup.key.property.clone(),
                unique: true,
            });
            site
        }
        exec::ExecNodeAccessPlan::AuthoritativeScan { predicate } => {
            from_node_authoritative_scan(predicate, bounded)
        }
        exec::ExecNodeAccessPlan::DynamicEquality { index, key, .. }
        | exec::ExecNodeAccessPlan::DynamicMembership { index, key, .. } => {
            from_equality_meta(catalog::ElementKind::Node, key, index.uniqueness, bounded)
        }
        exec::ExecNodeAccessPlan::RangeIndex { key, .. } => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Node,
                Some(key.label.clone()),
                AccessStrategy::RangeIndex,
                bounded,
            );
            site.indexes.insert(SelectedIndex::Range {
                property: key.property.clone(),
            });
            site
        }
        exec::ExecNodeAccessPlan::SecondarySet { set } => from_node_secondary_set(set, bounded),
        exec::ExecNodeAccessPlan::Substring {
            scope,
            query,
            residual,
        } => {
            let mut site = match scope {
                exec::ExecNodeSubstringScope::Label(label) => AccessSite::new(
                    catalog::ElementKind::Node,
                    Some(label.clone()),
                    AccessStrategy::SubstringIndex,
                    bounded,
                ),
                exec::ExecNodeSubstringScope::Set(set) => {
                    let mut site = from_node_secondary_set(set, bounded);
                    site.strategy = AccessStrategy::SubstringIndex;
                    site
                }
            };
            collect_substring_indexes(query, &mut site.indexes);
            site.push_residual(residual.predicate());
            site
        }
        exec::ExecNodeAccessPlan::VectorSearch { key, .. } => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Node,
                Some(key.label.clone()),
                AccessStrategy::VectorSearch,
                bounded,
            );
            site.indexes.insert(SelectedIndex::Vector {
                property: key.property.clone(),
            });
            site
        }
        exec::ExecNodeAccessPlan::TextSearch { key, .. } => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Node,
                Some(key.label.clone()),
                AccessStrategy::TextSearch,
                bounded,
            );
            site.indexes.insert(SelectedIndex::Text {
                property: key.property.clone(),
            });
            site
        }
        exec::ExecNodeAccessPlan::HybridSearch { plan } => from_hybrid_search(
            catalog::ElementKind::Node,
            plan,
            AccessStrategy::HybridSearch,
            bounded,
        ),
    }
}

fn from_edge_access(plan: &exec::ExecEdgeAccessPlan, bounded: bool) -> AccessSite {
    match plan {
        exec::ExecEdgeAccessPlan::Empty => AccessSite::new(
            catalog::ElementKind::Edge,
            None,
            AccessStrategy::Empty,
            bounded,
        ),
        exec::ExecEdgeAccessPlan::FromParam { .. } | exec::ExecEdgeAccessPlan::FromVar { .. } => {
            AccessSite::new(
                catalog::ElementKind::Edge,
                None,
                AccessStrategy::PointLookup,
                bounded,
            )
        }
        exec::ExecEdgeAccessPlan::AllScan => AccessSite::new(
            catalog::ElementKind::Edge,
            None,
            AccessStrategy::AllScan,
            bounded,
        ),
        exec::ExecEdgeAccessPlan::LabelScan { label } => AccessSite::new(
            catalog::ElementKind::Edge,
            Some(label.clone()),
            AccessStrategy::LabelScan,
            bounded,
        ),
        exec::ExecEdgeAccessPlan::Bitmap { bitmap } => from_edge_bitmap(bitmap, bounded),
        exec::ExecEdgeAccessPlan::Unique { lookup, .. } => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Edge,
                Some(lookup.key.label.clone()),
                AccessStrategy::UniqueEqualityIndex,
                bounded,
            );
            site.indexes.insert(SelectedIndex::Equality {
                property: lookup.key.property.clone(),
                unique: true,
            });
            site
        }
        exec::ExecEdgeAccessPlan::AuthoritativeScan { predicate } => {
            from_edge_authoritative_scan(predicate, bounded)
        }
        exec::ExecEdgeAccessPlan::DynamicEquality { index, key, .. }
        | exec::ExecEdgeAccessPlan::DynamicMembership { index, key, .. } => {
            from_equality_meta(catalog::ElementKind::Edge, key, index.uniqueness, bounded)
        }
        exec::ExecEdgeAccessPlan::RangeIndex { key, .. } => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Edge,
                Some(key.label.clone()),
                AccessStrategy::RangeIndex,
                bounded,
            );
            site.indexes.insert(SelectedIndex::Range {
                property: key.property.clone(),
            });
            site
        }
        exec::ExecEdgeAccessPlan::SecondarySet { set } => from_edge_secondary_set(set, bounded),
        exec::ExecEdgeAccessPlan::Substring {
            scope,
            query,
            residual,
        } => {
            let mut site = match scope {
                exec::ExecEdgeSubstringScope::Label(label) => AccessSite::new(
                    catalog::ElementKind::Edge,
                    Some(label.clone()),
                    AccessStrategy::SubstringIndex,
                    bounded,
                ),
                exec::ExecEdgeSubstringScope::Set(set) => {
                    let mut site = from_edge_secondary_set(set, bounded);
                    site.strategy = AccessStrategy::SubstringIndex;
                    site
                }
            };
            collect_substring_indexes(query, &mut site.indexes);
            site.push_residual(residual.predicate());
            site
        }
        exec::ExecEdgeAccessPlan::VectorSearch { key, .. } => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Edge,
                Some(key.label.clone()),
                AccessStrategy::VectorSearch,
                bounded,
            );
            site.indexes.insert(SelectedIndex::Vector {
                property: key.property.clone(),
            });
            site
        }
        exec::ExecEdgeAccessPlan::TextSearch { key, .. } => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Edge,
                Some(key.label.clone()),
                AccessStrategy::TextSearch,
                bounded,
            );
            site.indexes.insert(SelectedIndex::Text {
                property: key.property.clone(),
            });
            site
        }
        exec::ExecEdgeAccessPlan::HybridSearch { plan } => from_hybrid_search(
            catalog::ElementKind::Edge,
            plan,
            AccessStrategy::HybridSearch,
            bounded,
        ),
    }
}

fn from_hybrid_search(
    element: catalog::ElementKind,
    plan: &ir::HybridSearchPlan,
    strategy: AccessStrategy,
    bounded: bool,
) -> AccessSite {
    let mut site = AccessSite::new(element, Some(plan.label().clone()), strategy, bounded);
    for arm in plan.arms() {
        match arm {
            ir::RankArmRef::Vector(arm) => {
                site.indexes.insert(SelectedIndex::Vector {
                    property: arm.property.clone(),
                });
            }
            ir::RankArmRef::Text(arm) => {
                site.indexes.insert(SelectedIndex::Text {
                    property: arm.property.clone(),
                });
            }
        }
    }
    site
}

fn from_equality_meta(
    element: catalog::ElementKind,
    key: &catalog::ScopedPropertyKey,
    uniqueness: catalog::IndexUniqueness,
    bounded: bool,
) -> AccessSite {
    let unique = uniqueness == catalog::IndexUniqueness::Unique;
    let strategy = if unique {
        AccessStrategy::UniqueEqualityIndex
    } else {
        AccessStrategy::EqualityIndex
    };
    let mut site = AccessSite::new(element, Some(key.label.clone()), strategy, bounded);
    site.indexes.insert(SelectedIndex::Equality {
        property: key.property.clone(),
        unique,
    });
    site
}

fn from_node_bitmap(bitmap: &exec::ExecNodeBitmapExpr, bounded: bool) -> AccessSite {
    let mut indexes = BTreeSet::new();
    collect_node_bitmap_indexes(bitmap, &mut indexes);
    let strategy = node_bitmap_strategy(bitmap, &indexes);
    let mut site = AccessSite::new(
        catalog::ElementKind::Node,
        super::analyze::node_bitmap_label(bitmap).cloned(),
        strategy,
        bounded,
    );
    site.indexes = indexes;
    site
}

fn from_edge_bitmap(bitmap: &exec::ExecEdgeBitmapExpr, bounded: bool) -> AccessSite {
    let mut indexes = BTreeSet::new();
    collect_edge_bitmap_indexes(bitmap, &mut indexes);
    let strategy = edge_bitmap_strategy(bitmap, &indexes);
    let mut site = AccessSite::new(
        catalog::ElementKind::Edge,
        super::analyze::edge_bitmap_label(bitmap).cloned(),
        strategy,
        bounded,
    );
    site.indexes = indexes;
    site
}

fn node_bitmap_strategy(
    bitmap: &exec::ExecNodeBitmapExpr,
    indexes: &BTreeSet<SelectedIndex>,
) -> AccessStrategy {
    match bitmap {
        exec::ExecNodeBitmapExpr::PointRead { .. }
        | exec::ExecNodeBitmapExpr::BatchedUnionRead { .. } => AccessStrategy::EqualityIndex,
        exec::ExecNodeBitmapExpr::Intersect { .. } => AccessStrategy::IndexIntersection,
        exec::ExecNodeBitmapExpr::Union { .. } => {
            if indexes.len() == 1 {
                AccessStrategy::EqualityIndex
            } else {
                AccessStrategy::IndexUnion
            }
        }
    }
}

fn edge_bitmap_strategy(
    bitmap: &exec::ExecEdgeBitmapExpr,
    indexes: &BTreeSet<SelectedIndex>,
) -> AccessStrategy {
    match bitmap {
        exec::ExecEdgeBitmapExpr::PointRead { .. }
        | exec::ExecEdgeBitmapExpr::BatchedUnionRead { .. } => AccessStrategy::EqualityIndex,
        exec::ExecEdgeBitmapExpr::Intersect { .. } => AccessStrategy::IndexIntersection,
        exec::ExecEdgeBitmapExpr::Union { .. } => {
            if indexes.len() == 1 {
                AccessStrategy::EqualityIndex
            } else {
                AccessStrategy::IndexUnion
            }
        }
    }
}

fn collect_node_bitmap_indexes(
    bitmap: &exec::ExecNodeBitmapExpr,
    indexes: &mut BTreeSet<SelectedIndex>,
) {
    match bitmap {
        exec::ExecNodeBitmapExpr::PointRead { key, .. }
        | exec::ExecNodeBitmapExpr::BatchedUnionRead { key, .. } => {
            indexes.insert(SelectedIndex::Equality {
                property: key.property.clone(),
                unique: false,
            });
        }
        exec::ExecNodeBitmapExpr::Union { driver, rest }
        | exec::ExecNodeBitmapExpr::Intersect { driver, rest } => {
            collect_node_bitmap_indexes(driver, indexes);
            rest.iter()
                .for_each(|child| collect_node_bitmap_indexes(child, indexes));
        }
    }
}

fn collect_edge_bitmap_indexes(
    bitmap: &exec::ExecEdgeBitmapExpr,
    indexes: &mut BTreeSet<SelectedIndex>,
) {
    match bitmap {
        exec::ExecEdgeBitmapExpr::PointRead { key, .. }
        | exec::ExecEdgeBitmapExpr::BatchedUnionRead { key, .. } => {
            indexes.insert(SelectedIndex::Equality {
                property: key.property.clone(),
                unique: false,
            });
        }
        exec::ExecEdgeBitmapExpr::Union { driver, rest }
        | exec::ExecEdgeBitmapExpr::Intersect { driver, rest } => {
            collect_edge_bitmap_indexes(driver, indexes);
            rest.iter()
                .for_each(|child| collect_edge_bitmap_indexes(child, indexes));
        }
    }
}

fn from_node_secondary_set(set: &exec::ExecNodeSecondarySetPlan, bounded: bool) -> AccessSite {
    match set {
        exec::ExecNodeSecondarySetPlan::Empty => AccessSite::new(
            catalog::ElementKind::Node,
            None,
            AccessStrategy::Empty,
            bounded,
        ),
        exec::ExecNodeSecondarySetPlan::Bitmap(bitmap) => from_node_bitmap(bitmap, bounded),
        exec::ExecNodeSecondarySetPlan::Unique { lookup, .. } => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Node,
                Some(lookup.key.label.clone()),
                AccessStrategy::UniqueEqualityIndex,
                bounded,
            );
            site.indexes.insert(SelectedIndex::Equality {
                property: lookup.key.property.clone(),
                unique: true,
            });
            site
        }
        exec::ExecNodeSecondarySetPlan::UniqueUnion { key, .. } => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Node,
                Some(key.label.clone()),
                AccessStrategy::UniqueEqualityIndex,
                bounded,
            );
            site.indexes.insert(SelectedIndex::Equality {
                property: key.property.clone(),
                unique: true,
            });
            site
        }
        exec::ExecNodeSecondarySetPlan::AuthoritativeScan(predicate) => {
            from_node_authoritative_scan(predicate, bounded)
        }
        exec::ExecNodeSecondarySetPlan::DynamicEquality { index, key, .. }
        | exec::ExecNodeSecondarySetPlan::DynamicMembership { index, key, .. } => {
            from_equality_meta(catalog::ElementKind::Node, key, index.uniqueness, bounded)
        }
        exec::ExecNodeSecondarySetPlan::Range(driver) => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Node,
                Some(driver.key.label.clone()),
                AccessStrategy::RangeIndex,
                bounded,
            );
            site.indexes.insert(SelectedIndex::Range {
                property: driver.key.property.clone(),
            });
            site
        }
        exec::ExecNodeSecondarySetPlan::Intersect { driver, rest } => {
            let mut indexes = BTreeSet::new();
            let mut residuals = Vec::new();
            let mut properties = BTreeSet::new();
            core::iter::once(driver.as_ref())
                .chain(rest.iter())
                .for_each(|child| {
                    let child = from_node_secondary_set(child, bounded);
                    indexes.extend(child.indexes);
                    residuals.extend(child.residual_predicates);
                    properties.extend(child.residual_properties);
                });
            let mut site = AccessSite::new(
                catalog::ElementKind::Node,
                super::analyze::node_secondary_set_label(set).cloned(),
                AccessStrategy::IndexIntersection,
                bounded,
            );
            site.indexes = indexes;
            site.residual_predicates = residuals;
            site.residual_properties = properties;
            site
        }
        exec::ExecNodeSecondarySetPlan::Union { driver, rest } => {
            let mut indexes = BTreeSet::new();
            let mut residuals = Vec::new();
            let mut properties = BTreeSet::new();
            let mut has_scan = false;
            core::iter::once(driver.as_ref())
                .chain(rest.iter())
                .for_each(|child| {
                    let child = from_node_secondary_set(child, bounded);
                    has_scan |= !child.strategy.uses_index();
                    indexes.extend(child.indexes);
                    residuals.extend(child.residual_predicates);
                    properties.extend(child.residual_properties);
                });
            let strategy = if !has_scan && indexes.len() == 1 {
                match indexes.iter().next() {
                    Some(SelectedIndex::Equality { unique: true, .. }) => {
                        AccessStrategy::UniqueEqualityIndex
                    }
                    Some(SelectedIndex::Equality { unique: false, .. }) => {
                        AccessStrategy::EqualityIndex
                    }
                    Some(SelectedIndex::Range { .. }) => AccessStrategy::RangeIndex,
                    Some(
                        SelectedIndex::Substring { .. }
                        | SelectedIndex::Vector { .. }
                        | SelectedIndex::Text { .. },
                    )
                    | None => AccessStrategy::IndexUnion,
                }
            } else {
                AccessStrategy::IndexUnion
            };
            let mut site = AccessSite::new(
                catalog::ElementKind::Node,
                super::analyze::node_secondary_set_label(set).cloned(),
                strategy,
                bounded,
            );
            site.indexes = indexes;
            site.residual_predicates = residuals;
            site.residual_properties = properties;
            site
        }
        exec::ExecNodeSecondarySetPlan::OrderedIntersect { driver, filters } => {
            let mut indexes = BTreeSet::new();
            indexes.insert(SelectedIndex::Range {
                property: driver.key.property.clone(),
            });
            let mut residuals = Vec::new();
            let mut properties = BTreeSet::new();
            filters.iter().for_each(|filter| {
                let child = from_node_secondary_set(filter, bounded);
                indexes.extend(child.indexes);
                residuals.extend(child.residual_predicates);
                properties.extend(child.residual_properties);
            });
            let mut site = AccessSite::new(
                catalog::ElementKind::Node,
                Some(driver.key.label.clone()),
                AccessStrategy::IndexIntersection,
                bounded,
            );
            site.indexes = indexes;
            site.residual_predicates = residuals;
            site.residual_properties = properties;
            site
        }
    }
}

fn from_edge_secondary_set(set: &exec::ExecEdgeSecondarySetPlan, bounded: bool) -> AccessSite {
    match set {
        exec::ExecEdgeSecondarySetPlan::Empty => AccessSite::new(
            catalog::ElementKind::Edge,
            None,
            AccessStrategy::Empty,
            bounded,
        ),
        exec::ExecEdgeSecondarySetPlan::Bitmap(bitmap) => from_edge_bitmap(bitmap, bounded),
        exec::ExecEdgeSecondarySetPlan::Unique { lookup, .. } => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Edge,
                Some(lookup.key.label.clone()),
                AccessStrategy::UniqueEqualityIndex,
                bounded,
            );
            site.indexes.insert(SelectedIndex::Equality {
                property: lookup.key.property.clone(),
                unique: true,
            });
            site
        }
        exec::ExecEdgeSecondarySetPlan::UniqueUnion { key, .. } => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Edge,
                Some(key.label.clone()),
                AccessStrategy::UniqueEqualityIndex,
                bounded,
            );
            site.indexes.insert(SelectedIndex::Equality {
                property: key.property.clone(),
                unique: true,
            });
            site
        }
        exec::ExecEdgeSecondarySetPlan::AuthoritativeScan(predicate) => {
            from_edge_authoritative_scan(predicate, bounded)
        }
        exec::ExecEdgeSecondarySetPlan::DynamicEquality { index, key, .. }
        | exec::ExecEdgeSecondarySetPlan::DynamicMembership { index, key, .. } => {
            from_equality_meta(catalog::ElementKind::Edge, key, index.uniqueness, bounded)
        }
        exec::ExecEdgeSecondarySetPlan::Range(driver) => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Edge,
                Some(driver.key.label.clone()),
                AccessStrategy::RangeIndex,
                bounded,
            );
            site.indexes.insert(SelectedIndex::Range {
                property: driver.key.property.clone(),
            });
            site
        }
        exec::ExecEdgeSecondarySetPlan::Intersect { driver, rest } => {
            let mut indexes = BTreeSet::new();
            let mut residuals = Vec::new();
            let mut properties = BTreeSet::new();
            core::iter::once(driver.as_ref())
                .chain(rest.iter())
                .for_each(|child| {
                    let child = from_edge_secondary_set(child, bounded);
                    indexes.extend(child.indexes);
                    residuals.extend(child.residual_predicates);
                    properties.extend(child.residual_properties);
                });
            let mut site = AccessSite::new(
                catalog::ElementKind::Edge,
                super::analyze::edge_secondary_set_label(set).cloned(),
                AccessStrategy::IndexIntersection,
                bounded,
            );
            site.indexes = indexes;
            site.residual_predicates = residuals;
            site.residual_properties = properties;
            site
        }
        exec::ExecEdgeSecondarySetPlan::Union { driver, rest } => {
            let mut indexes = BTreeSet::new();
            let mut residuals = Vec::new();
            let mut properties = BTreeSet::new();
            let mut has_scan = false;
            core::iter::once(driver.as_ref())
                .chain(rest.iter())
                .for_each(|child| {
                    let child = from_edge_secondary_set(child, bounded);
                    has_scan |= !child.strategy.uses_index();
                    indexes.extend(child.indexes);
                    residuals.extend(child.residual_predicates);
                    properties.extend(child.residual_properties);
                });
            let strategy = if !has_scan && indexes.len() == 1 {
                match indexes.iter().next() {
                    Some(SelectedIndex::Equality { unique: true, .. }) => {
                        AccessStrategy::UniqueEqualityIndex
                    }
                    Some(SelectedIndex::Equality { unique: false, .. }) => {
                        AccessStrategy::EqualityIndex
                    }
                    Some(SelectedIndex::Range { .. }) => AccessStrategy::RangeIndex,
                    Some(
                        SelectedIndex::Substring { .. }
                        | SelectedIndex::Vector { .. }
                        | SelectedIndex::Text { .. },
                    )
                    | None => AccessStrategy::IndexUnion,
                }
            } else {
                AccessStrategy::IndexUnion
            };
            let mut site = AccessSite::new(
                catalog::ElementKind::Edge,
                super::analyze::edge_secondary_set_label(set).cloned(),
                strategy,
                bounded,
            );
            site.indexes = indexes;
            site.residual_predicates = residuals;
            site.residual_properties = properties;
            site
        }
        exec::ExecEdgeSecondarySetPlan::OrderedIntersect { driver, filters } => {
            let mut indexes = BTreeSet::new();
            indexes.insert(SelectedIndex::Range {
                property: driver.key.property.clone(),
            });
            let mut residuals = Vec::new();
            let mut properties = BTreeSet::new();
            filters.iter().for_each(|filter| {
                let child = from_edge_secondary_set(filter, bounded);
                indexes.extend(child.indexes);
                residuals.extend(child.residual_predicates);
                properties.extend(child.residual_properties);
            });
            let mut site = AccessSite::new(
                catalog::ElementKind::Edge,
                Some(driver.key.label.clone()),
                AccessStrategy::IndexIntersection,
                bounded,
            );
            site.indexes = indexes;
            site.residual_predicates = residuals;
            site.residual_properties = properties;
            site
        }
    }
}

fn from_node_authoritative_scan(
    predicate: &exec::ExecNodeAuthoritativeScanPredicate,
    bounded: bool,
) -> AccessSite {
    match predicate {
        exec::ExecNodeAuthoritativeScanPredicate::NullEquality { key } => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Node,
                Some(key.label.clone()),
                AccessStrategy::AuthoritativeScan,
                bounded,
            );
            site.residual_predicates
                .push(format!("{} = ?", key.property));
            site.residual_properties.insert(key.property.clone());
            site
        }
        exec::ExecNodeAuthoritativeScanPredicate::Predicate(predicate) => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Node,
                None,
                AccessStrategy::AuthoritativeScan,
                bounded,
            );
            site.push_residual(predicate.predicate());
            site
        }
    }
}

fn from_edge_authoritative_scan(
    predicate: &exec::ExecEdgeAuthoritativeScanPredicate,
    bounded: bool,
) -> AccessSite {
    match predicate {
        exec::ExecEdgeAuthoritativeScanPredicate::NullEquality { key } => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Edge,
                Some(key.label.clone()),
                AccessStrategy::AuthoritativeScan,
                bounded,
            );
            site.residual_predicates
                .push(format!("{} = ?", key.property));
            site.residual_properties.insert(key.property.clone());
            site
        }
        exec::ExecEdgeAuthoritativeScanPredicate::Predicate(predicate) => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Edge,
                None,
                AccessStrategy::AuthoritativeScan,
                bounded,
            );
            site.push_residual(predicate.predicate());
            site
        }
    }
}

fn collect_substring_indexes(
    query: &ir::SubstringQueryPlan,
    indexes: &mut BTreeSet<SelectedIndex>,
) {
    match query {
        ir::SubstringQueryPlan::Leaf(leaf) => {
            let property = match &leaf.key.source {
                catalog::SubstringSource::Property(property) => property.clone(),
                catalog::SubstringSource::AllStrings => {
                    ir::NonEmptyString::from_static(catalog::ALL_STRINGS_PROPERTY)
                }
            };
            indexes.insert(SelectedIndex::Substring { property });
        }
        ir::SubstringQueryPlan::And(children) | ir::SubstringQueryPlan::Or(children) => children
            .iter()
            .for_each(|child| collect_substring_indexes(child, indexes)),
    }
}

fn from_kv_read(read: &exec::KvReadPlan) -> AccessSite {
    match read {
        exec::KvReadPlan::Get { key } => AccessSite::new(
            super::analyze::element_for_keyspace(key.keyspace()),
            None,
            AccessStrategy::PointLookup,
            true,
        ),
        exec::KvReadPlan::MultiGet(plan) => AccessSite::new(
            super::analyze::element_for_keyspace(plan.keyspace()),
            None,
            AccessStrategy::PointLookup,
            true,
        ),
        exec::KvReadPlan::RangeScan {
            keyspace,
            start,
            end,
            limit,
        } => {
            let bounded = limit.is_some()
                || !matches!(start, exec::KvKeyBound::Unbounded)
                || !matches!(end, exec::KvKeyBound::Unbounded);
            AccessSite::new(
                super::analyze::element_for_keyspace(*keyspace),
                None,
                AccessStrategy::AllScan,
                bounded,
            )
        }
        exec::KvReadPlan::PrefixScan {
            keyspace, limit, ..
        } => AccessSite::new(
            super::analyze::element_for_keyspace(*keyspace),
            None,
            AccessStrategy::PointLookup,
            limit.is_some(),
        ),
    }
}

fn count_window_bounded(window: &exec::ExecCountWindowPlan) -> bool {
    matches!(window.take, exec::ExecCountTake::AtMost(_))
}

fn from_count_plan(plan: &exec::ExecCountPlan) -> Vec<AccessSite> {
    match plan {
        exec::ExecCountPlan::Constant(_)
        | exec::ExecCountPlan::RuntimeInput { .. }
        | exec::ExecCountPlan::InputRows { .. }
        | exec::ExecCountPlan::InputScalars { .. } => Vec::new(),
        exec::ExecCountPlan::NodeBitmap(plan) => {
            vec![from_node_bitmap(
                &plan.bitmap,
                count_window_bounded(&plan.window),
            )]
        }
        exec::ExecCountPlan::EdgeBitmap(plan) => {
            vec![from_edge_bitmap(
                &plan.bitmap,
                count_window_bounded(&plan.window),
            )]
        }
        exec::ExecCountPlan::NodeUnique(plan) => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Node,
                Some(plan.lookup.key.label.clone()),
                AccessStrategy::UniqueEqualityIndex,
                count_window_bounded(&plan.window),
            );
            site.indexes.insert(SelectedIndex::Equality {
                property: plan.lookup.key.property.clone(),
                unique: true,
            });
            vec![site]
        }
        exec::ExecCountPlan::EdgeUnique(plan) => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Edge,
                Some(plan.lookup.key.label.clone()),
                AccessStrategy::UniqueEqualityIndex,
                count_window_bounded(&plan.window),
            );
            site.indexes.insert(SelectedIndex::Equality {
                property: plan.lookup.key.property.clone(),
                unique: true,
            });
            vec![site]
        }
        exec::ExecCountPlan::NodeRange(plan) => {
            let mut indexes = BTreeSet::new();
            indexes.insert(SelectedIndex::Range {
                property: plan.driver.key.property.clone(),
            });
            let strategy = match &plan.membership {
                exec::ExecNodeRangeMembershipPlan::All => AccessStrategy::RangeIndex,
                exec::ExecNodeRangeMembershipPlan::BitmapFilters(filters) => {
                    filters
                        .iter()
                        .for_each(|bitmap| collect_node_bitmap_indexes(bitmap, &mut indexes));
                    AccessStrategy::IndexIntersection
                }
            };
            let mut site = AccessSite::new(
                catalog::ElementKind::Node,
                Some(plan.driver.key.label.clone()),
                strategy,
                count_window_bounded(&plan.window),
            );
            site.indexes = indexes;
            vec![site]
        }
        exec::ExecCountPlan::EdgeRange(plan) => {
            let mut indexes = BTreeSet::new();
            indexes.insert(SelectedIndex::Range {
                property: plan.driver.key.property.clone(),
            });
            let strategy = match &plan.membership {
                exec::ExecEdgeRangeMembershipPlan::All => AccessStrategy::RangeIndex,
                exec::ExecEdgeRangeMembershipPlan::BitmapFilters(filters) => {
                    filters
                        .iter()
                        .for_each(|bitmap| collect_edge_bitmap_indexes(bitmap, &mut indexes));
                    AccessStrategy::IndexIntersection
                }
            };
            let mut site = AccessSite::new(
                catalog::ElementKind::Edge,
                Some(plan.driver.key.label.clone()),
                strategy,
                count_window_bounded(&plan.window),
            );
            site.indexes = indexes;
            vec![site]
        }
        exec::ExecCountPlan::NodeAuthoritativeScan(plan) => vec![from_node_authoritative_scan(
            &plan.predicate,
            count_window_bounded(&plan.window),
        )],
        exec::ExecCountPlan::EdgeAuthoritativeScan(plan) => vec![from_edge_authoritative_scan(
            &plan.predicate,
            count_window_bounded(&plan.window),
        )],
        exec::ExecCountPlan::NodePointReads { .. } => {
            vec![point_lookup(catalog::ElementKind::Node, true)]
        }
        exec::ExecCountPlan::NodeRuntimeInput { window, .. } => vec![point_lookup(
            catalog::ElementKind::Node,
            count_window_bounded(window),
        )],
        exec::ExecCountPlan::EdgePointReads { .. } => {
            vec![point_lookup(catalog::ElementKind::Edge, true)]
        }
        exec::ExecCountPlan::EdgeRuntimeInput { window, .. } => vec![point_lookup(
            catalog::ElementKind::Edge,
            count_window_bounded(window),
        )],
        exec::ExecCountPlan::NodeFullScan { window } => vec![AccessSite::new(
            catalog::ElementKind::Node,
            None,
            AccessStrategy::AllScan,
            count_window_bounded(window),
        )],
        exec::ExecCountPlan::EdgeFullScan { window } => vec![AccessSite::new(
            catalog::ElementKind::Edge,
            None,
            AccessStrategy::AllScan,
            count_window_bounded(window),
        )],
        exec::ExecCountPlan::NodeLabelBitmap { label, window } => vec![AccessSite::new(
            catalog::ElementKind::Node,
            Some(label.clone()),
            AccessStrategy::LabelScan,
            count_window_bounded(window),
        )],
        exec::ExecCountPlan::EdgeLabelBitmap { label, window } => vec![AccessSite::new(
            catalog::ElementKind::Edge,
            Some(label.clone()),
            AccessStrategy::LabelScan,
            count_window_bounded(window),
        )],
        exec::ExecCountPlan::NodeVectorSearch(plan) => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Node,
                Some(plan.key.label.clone()),
                AccessStrategy::VectorSearch,
                count_window_bounded(&plan.window),
            );
            site.indexes.insert(SelectedIndex::Vector {
                property: plan.key.property.clone(),
            });
            vec![site]
        }
        exec::ExecCountPlan::EdgeVectorSearch(plan) => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Edge,
                Some(plan.key.label.clone()),
                AccessStrategy::VectorSearch,
                count_window_bounded(&plan.window),
            );
            site.indexes.insert(SelectedIndex::Vector {
                property: plan.key.property.clone(),
            });
            vec![site]
        }
        exec::ExecCountPlan::NodeTextSearch(plan) => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Node,
                Some(plan.key.label.clone()),
                AccessStrategy::TextSearch,
                count_window_bounded(&plan.window),
            );
            site.indexes.insert(SelectedIndex::Text {
                property: plan.key.property.clone(),
            });
            vec![site]
        }
        exec::ExecCountPlan::EdgeTextSearch(plan) => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Edge,
                Some(plan.key.label.clone()),
                AccessStrategy::TextSearch,
                count_window_bounded(&plan.window),
            );
            site.indexes.insert(SelectedIndex::Text {
                property: plan.key.property.clone(),
            });
            vec![site]
        }
        exec::ExecCountPlan::NodeDynamicEquality(plan) => vec![from_equality_meta(
            catalog::ElementKind::Node,
            &plan.key,
            plan.index.uniqueness,
            count_window_bounded(&plan.window),
        )],
        exec::ExecCountPlan::EdgeDynamicEquality(plan) => vec![from_equality_meta(
            catalog::ElementKind::Edge,
            &plan.key,
            plan.index.uniqueness,
            count_window_bounded(&plan.window),
        )],
        exec::ExecCountPlan::NodeDynamicMembership(plan) => vec![from_equality_meta(
            catalog::ElementKind::Node,
            &plan.key,
            plan.index.uniqueness,
            count_window_bounded(&plan.window),
        )],
        exec::ExecCountPlan::EdgeDynamicMembership(plan) => vec![from_equality_meta(
            catalog::ElementKind::Edge,
            &plan.key,
            plan.index.uniqueness,
            count_window_bounded(&plan.window),
        )],
        exec::ExecCountPlan::Stream(stream) => {
            from_count_cursor(&stream.cursor, count_window_bounded(&stream.window)).into_vec()
        }
    }
}

#[derive(Default)]
struct CountCursorSites {
    settled: Vec<AccessSite>,
    active: Vec<AccessSite>,
}

impl CountCursorSites {
    fn single(site: AccessSite) -> Self {
        Self {
            settled: Vec::new(),
            active: vec![site],
        }
    }

    fn push_residual(&mut self, predicate: &helix_ast::expr::Predicate) {
        self.active
            .iter_mut()
            .for_each(|site| site.push_residual(predicate));
    }

    fn settle(mut self) -> Self {
        self.settled.append(&mut self.active);
        self
    }

    fn into_vec(mut self) -> Vec<AccessSite> {
        self.settled.append(&mut self.active);
        self.settled
    }
}

fn from_count_cursor(cursor: &exec::ExecCountCursorPlan, bounded: bool) -> CountCursorSites {
    match cursor {
        exec::ExecCountCursorPlan::EmptyRows
        | exec::ExecCountCursorPlan::InputRows
        | exec::ExecCountCursorPlan::RuntimeInput(_) => CountCursorSites::default(),
        exec::ExecCountCursorPlan::NodeBitmap(bitmap) => {
            CountCursorSites::single(from_node_bitmap(bitmap, bounded))
        }
        exec::ExecCountCursorPlan::EdgeBitmap(bitmap) => {
            CountCursorSites::single(from_edge_bitmap(bitmap, bounded))
        }
        exec::ExecCountCursorPlan::NodeUnique { lookup, .. } => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Node,
                Some(lookup.key.label.clone()),
                AccessStrategy::UniqueEqualityIndex,
                bounded,
            );
            site.indexes.insert(SelectedIndex::Equality {
                property: lookup.key.property.clone(),
                unique: true,
            });
            CountCursorSites::single(site)
        }
        exec::ExecCountCursorPlan::NodeUniqueBatch { key, .. } => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Node,
                Some(key.label.clone()),
                AccessStrategy::UniqueEqualityIndex,
                bounded,
            );
            site.indexes.insert(SelectedIndex::Equality {
                property: key.property.clone(),
                unique: true,
            });
            CountCursorSites::single(site)
        }
        exec::ExecCountCursorPlan::EdgeUnique { lookup, .. } => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Edge,
                Some(lookup.key.label.clone()),
                AccessStrategy::UniqueEqualityIndex,
                bounded,
            );
            site.indexes.insert(SelectedIndex::Equality {
                property: lookup.key.property.clone(),
                unique: true,
            });
            CountCursorSites::single(site)
        }
        exec::ExecCountCursorPlan::EdgeUniqueBatch { key, .. } => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Edge,
                Some(key.label.clone()),
                AccessStrategy::UniqueEqualityIndex,
                bounded,
            );
            site.indexes.insert(SelectedIndex::Equality {
                property: key.property.clone(),
                unique: true,
            });
            CountCursorSites::single(site)
        }
        exec::ExecCountCursorPlan::NodeRange(driver) => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Node,
                Some(driver.key.label.clone()),
                AccessStrategy::RangeIndex,
                bounded,
            );
            site.indexes.insert(SelectedIndex::Range {
                property: driver.key.property.clone(),
            });
            CountCursorSites::single(site)
        }
        exec::ExecCountCursorPlan::EdgeRange(driver) => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Edge,
                Some(driver.key.label.clone()),
                AccessStrategy::RangeIndex,
                bounded,
            );
            site.indexes.insert(SelectedIndex::Range {
                property: driver.key.property.clone(),
            });
            CountCursorSites::single(site)
        }
        exec::ExecCountCursorPlan::NodeAuthoritativeScan(predicate) => {
            CountCursorSites::single(from_node_authoritative_scan(predicate, bounded))
        }
        exec::ExecCountCursorPlan::EdgeAuthoritativeScan(predicate) => {
            CountCursorSites::single(from_edge_authoritative_scan(predicate, bounded))
        }
        exec::ExecCountCursorPlan::NodePointReads(_) => {
            CountCursorSites::single(point_lookup(catalog::ElementKind::Node, true))
        }
        exec::ExecCountCursorPlan::NodeRuntimeInput(_) => {
            CountCursorSites::single(point_lookup(catalog::ElementKind::Node, bounded))
        }
        exec::ExecCountCursorPlan::EdgePointReads(_) => {
            CountCursorSites::single(point_lookup(catalog::ElementKind::Edge, true))
        }
        exec::ExecCountCursorPlan::EdgeRuntimeInput(_) => {
            CountCursorSites::single(point_lookup(catalog::ElementKind::Edge, bounded))
        }
        exec::ExecCountCursorPlan::NodeFullScan => CountCursorSites::single(AccessSite::new(
            catalog::ElementKind::Node,
            None,
            AccessStrategy::AllScan,
            bounded,
        )),
        exec::ExecCountCursorPlan::EdgeFullScan => CountCursorSites::single(AccessSite::new(
            catalog::ElementKind::Edge,
            None,
            AccessStrategy::AllScan,
            bounded,
        )),
        exec::ExecCountCursorPlan::NodeLabelBitmap(label) => {
            CountCursorSites::single(AccessSite::new(
                catalog::ElementKind::Node,
                Some(label.clone()),
                AccessStrategy::LabelScan,
                bounded,
            ))
        }
        exec::ExecCountCursorPlan::EdgeLabelBitmap(label) => {
            CountCursorSites::single(AccessSite::new(
                catalog::ElementKind::Edge,
                Some(label.clone()),
                AccessStrategy::LabelScan,
                bounded,
            ))
        }
        exec::ExecCountCursorPlan::NodeVectorSearch { key, .. } => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Node,
                Some(key.label.clone()),
                AccessStrategy::VectorSearch,
                bounded,
            );
            site.indexes.insert(SelectedIndex::Vector {
                property: key.property.clone(),
            });
            CountCursorSites::single(site)
        }
        exec::ExecCountCursorPlan::EdgeVectorSearch { key, .. } => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Edge,
                Some(key.label.clone()),
                AccessStrategy::VectorSearch,
                bounded,
            );
            site.indexes.insert(SelectedIndex::Vector {
                property: key.property.clone(),
            });
            CountCursorSites::single(site)
        }
        exec::ExecCountCursorPlan::NodeTextSearch { key, .. } => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Node,
                Some(key.label.clone()),
                AccessStrategy::TextSearch,
                bounded,
            );
            site.indexes.insert(SelectedIndex::Text {
                property: key.property.clone(),
            });
            CountCursorSites::single(site)
        }
        exec::ExecCountCursorPlan::EdgeTextSearch { key, .. } => {
            let mut site = AccessSite::new(
                catalog::ElementKind::Edge,
                Some(key.label.clone()),
                AccessStrategy::TextSearch,
                bounded,
            );
            site.indexes.insert(SelectedIndex::Text {
                property: key.property.clone(),
            });
            CountCursorSites::single(site)
        }
        exec::ExecCountCursorPlan::NodeDynamicEquality { index, key, .. }
        | exec::ExecCountCursorPlan::NodeDynamicMembership { index, key, .. } => {
            CountCursorSites::single(from_equality_meta(
                catalog::ElementKind::Node,
                key,
                index.uniqueness,
                bounded,
            ))
        }
        exec::ExecCountCursorPlan::EdgeDynamicEquality { index, key, .. }
        | exec::ExecCountCursorPlan::EdgeDynamicMembership { index, key, .. } => {
            CountCursorSites::single(from_equality_meta(
                catalog::ElementKind::Edge,
                key,
                index.uniqueness,
                bounded,
            ))
        }
        exec::ExecCountCursorPlan::NodeSubstring {
            scope,
            query,
            residual,
        } => {
            let mut site = match scope {
                exec::ExecNodeSubstringScope::Label(label) => AccessSite::new(
                    catalog::ElementKind::Node,
                    Some(label.clone()),
                    AccessStrategy::SubstringIndex,
                    bounded,
                ),
                exec::ExecNodeSubstringScope::Set(set) => {
                    let mut site = from_node_secondary_set(set, bounded);
                    site.strategy = AccessStrategy::SubstringIndex;
                    site
                }
            };
            collect_substring_indexes(query, &mut site.indexes);
            site.push_residual(residual.predicate());
            CountCursorSites::single(site)
        }
        exec::ExecCountCursorPlan::EdgeSubstring {
            scope,
            query,
            residual,
        } => {
            let mut site = match scope {
                exec::ExecEdgeSubstringScope::Label(label) => AccessSite::new(
                    catalog::ElementKind::Edge,
                    Some(label.clone()),
                    AccessStrategy::SubstringIndex,
                    bounded,
                ),
                exec::ExecEdgeSubstringScope::Set(set) => {
                    let mut site = from_edge_secondary_set(set, bounded);
                    site.strategy = AccessStrategy::SubstringIndex;
                    site
                }
            };
            collect_substring_indexes(query, &mut site.indexes);
            site.push_residual(residual.predicate());
            CountCursorSites::single(site)
        }
        exec::ExecCountCursorPlan::Intersect { driver, rest } => {
            merge_count_cursor_sites(driver, rest, bounded, true)
        }
        exec::ExecCountCursorPlan::Union { driver, rest } => {
            merge_count_cursor_sites(driver, rest, bounded, false)
        }
        exec::ExecCountCursorPlan::Filter { input, predicate } => {
            let mut sites = from_count_cursor(input, bounded);
            sites.push_residual(predicate.predicate());
            sites
        }
        exec::ExecCountCursorPlan::IndexMembership { input, plan } => {
            let mut sites = from_count_cursor(input, bounded);
            if let Some(residual) = &plan.residual {
                sites.push_residual(residual.predicate());
            }
            sites
        }
        exec::ExecCountCursorPlan::Window { input, window } => {
            from_count_cursor(input, bounded || count_window_bounded(window))
        }
        exec::ExecCountCursorPlan::Grep { input, .. }
        | exec::ExecCountCursorPlan::Order { input, .. }
        | exec::ExecCountCursorPlan::Variable { input, .. }
        | exec::ExecCountCursorPlan::Distinct { input, .. }
        | exec::ExecCountCursorPlan::VectorSearch { input, .. }
        | exec::ExecCountCursorPlan::TextSearch { input, .. } => from_count_cursor(input, bounded),
        exec::ExecCountCursorPlan::Expand { input, .. } => from_count_cursor(input, false).settle(),
    }
}

fn merge_count_cursor_sites(
    driver: &exec::ExecCountCursorPlan,
    rest: &[exec::ExecCountCursorPlan],
    bounded: bool,
    intersect: bool,
) -> CountCursorSites {
    let mut settled = Vec::new();
    let mut active = Vec::new();
    for child in core::iter::once(driver).chain(rest.iter()) {
        let mut child_sites = from_count_cursor(child, bounded);
        settled.append(&mut child_sites.settled);
        active.append(&mut child_sites.active);
    }
    let Some(first) = active.first() else {
        return CountCursorSites { settled, active };
    };
    let element = first.element;
    let same_element = active.iter().all(|site| site.element == element);
    let label = active.iter().find_map(|site| site.label.clone());
    let compatible_label = active
        .iter()
        .all(|site| site.label.is_none() || site.label == label);
    let has_branch_residuals = active
        .iter()
        .any(|site| !site.residual_predicates.is_empty());

    if !same_element
        || (!intersect && (!settled.is_empty() || !compatible_label || has_branch_residuals))
    {
        return CountCursorSites { settled, active };
    }

    let mut indexes = BTreeSet::new();
    let mut residuals = Vec::new();
    let mut properties = BTreeSet::new();
    let mut has_scan = false;
    for child in active {
        has_scan |= !child.strategy.uses_index();
        indexes.extend(child.indexes);
        residuals.extend(child.residual_predicates);
        properties.extend(child.residual_properties);
    }
    let strategy = if intersect {
        AccessStrategy::IndexIntersection
    } else if !has_scan && indexes.len() == 1 {
        match indexes.iter().next() {
            Some(SelectedIndex::Equality { unique: true, .. }) => {
                AccessStrategy::UniqueEqualityIndex
            }
            Some(SelectedIndex::Equality { unique: false, .. }) => AccessStrategy::EqualityIndex,
            Some(SelectedIndex::Range { .. }) => AccessStrategy::RangeIndex,
            Some(
                SelectedIndex::Substring { .. }
                | SelectedIndex::Vector { .. }
                | SelectedIndex::Text { .. },
            )
            | None => AccessStrategy::IndexUnion,
        }
    } else {
        AccessStrategy::IndexUnion
    };
    let mut site = AccessSite::new(element, label, strategy, bounded);
    site.indexes = indexes;
    site.residual_predicates = residuals;
    site.residual_properties = properties;
    CountCursorSites {
        settled,
        active: vec![site],
    }
}
