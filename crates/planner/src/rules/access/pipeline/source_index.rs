//! Required index access for leading stream filters.
//!
//! An indexed filter must never be decided by reading records row by row. A
//! filter directly over an access source (`N<L>.where(..)`,
//! `E<L>.where(..)`, or the first filter of an access pipeline) can change
//! the source itself: when a property index serves any of its conjuncts, the
//! source becomes the intersection of every index-served conjunct, and only
//! the conjuncts no index answers stay behind as a residual filter over that
//! narrowed source. A filter the source already answers exactly is dropped.
//! The one exception is a unique key: a conjunct that equates a unique-indexed
//! property with one value, or a list of values, becomes the source on
//! its own, and every other conjunct is evaluated on its candidates (see
//! [`required_index_access_filter`]).
//! Root wrappers inline their streams, so the rule also rewrites the leading
//! filters inside them. A source whose rows a filter must keep is left alone:
//! an intersection would emit each parameter or variable ID once, and would
//! match no search row, which carries `$distance` or `$score`. Index
//! membership decides its node filters instead.
//!
//! A substring index never decides a conjunct exactly: it only narrows the
//! rows a residual is evaluated on. So once no property index applies, a
//! leading filter over a label scan or an unordered index set whose residual
//! has a conjunct a substring index of the label serves becomes one
//! [`ir::SubstringFilterPlan`] over that source, carrying the whole residual;
//! a leading grep step over such a source keeps its step and gains the
//! substring filter of its own `matches` predicate in front of it. A leading
//! filter no substring index serves, directly followed by such a grep step,
//! becomes one substring filter of the filter's residual and the step's
//! `matches` predicate, and the step stays behind it. Either way every row
//! is still decided by the scan path's evaluator, and the executor chooses
//! at runtime between the index and a scan of the source. A row the filter
//! keeps has the step's pattern evaluated twice, by the filter and by the
//! step, which still computes the row's `$matches`.
//!
//! A leading text search over a source that covers the searched index's
//! partition (a full or label scan, or the equality lookup of the tenant it
//! searches) becomes the index-wide text search, so the scope is never read
//! only to be ranked (see [`super::search_domain`]).
//!
//! The rewrite is required, not an alternative. The implementation rules of
//! every kind it matches refuse any expression [`source_index_rewrite`]
//! would change (see `RuleApplicability::StreamSourceIndexCandidate`), so a
//! label scan plus a per-row filter over an index-served conjunct never
//! reaches a physical plan, whatever its cost, the statistics, or the
//! exploration budget. The rule keeps running after the budget stops
//! optional exploration, and its output holds no leading filter an index
//! serves, so that output is implemented directly and every memo group keeps
//! a physical alternative. The optional explorers produce the same full and
//! partial rewrites, which the memo deduplicates, plus the label-domain
//! alternatives, which stay optional.

use super::super::filter::required_index_access_filter;
use crate::{catalog, context, ir, logical, optimizer, rules};

/// Rewrite every leading stream filter a property index serves into index
/// access.
pub struct AccessSourceIndexFilterRule {
    metadata: rules::RuleMetadata,
}

impl Default for AccessSourceIndexFilterRule {
    fn default() -> Self {
        Self {
            metadata: rules::RuleMetadata::new(
                rules::RuleId::known(rules::KnownRuleId::AccessSourceIndexFilter),
                rules::RuleKind::Exploration,
            ),
        }
    }
}

impl optimizer::OptimizerRule for AccessSourceIndexFilterRule {
    fn metadata(&self) -> &rules::RuleMetadata {
        &self.metadata
    }

    fn apply(&self, input: optimizer::RuleInput<'_>) -> optimizer::RuleResult {
        source_index_rewrite(input.expr, input.indexes, input.planner_limits)
            .map(rules::logical_result)
            .unwrap_or(optimizer::RuleResult::NotApplicable)
    }
}

/// `expr` with every leading stream filter a property index serves replaced
/// by index access, or `None` when it has none.
///
/// The implementation rules of the matched expression kinds call this to
/// defer to the rewrite, so the refusal and the rewrite never disagree. The
/// rewrite is idempotent: it returns `None` for its own output, whose
/// leading residual, if any, holds only conjuncts no index answers.
pub(in crate::rules) fn source_index_rewrite(
    expr: &logical::LogicalExpr,
    indexes: &catalog::IndexCatalogSnapshot,
    planner_limits: &context::PlannerLimits,
) -> Option<logical::LogicalExpr> {
    super::rewrite_stream_expr(
        expr,
        &Rewrite {
            indexes,
            planner_limits,
        },
    )
}

struct Rewrite<'a> {
    indexes: &'a catalog::IndexCatalogSnapshot,
    planner_limits: &'a context::PlannerLimits,
}

impl super::StreamFilterRewrite for Rewrite<'_> {
    fn access_filter(&self, filter: &logical::AccessFilter) -> Option<logical::AccessStream> {
        self.leading_filter(filter, &[])
    }

    fn access_pipeline(&self, pipeline: &logical::AccessPipeline) -> Option<logical::AccessStream> {
        match pipeline.ops() {
            [logical::StreamPipelineOp::Filter { predicate }, rest @ ..] => {
                let filter =
                    logical::AccessFilter::new(pipeline.access().clone(), predicate.clone());
                self.leading_filter(&filter, rest)
            }
            [logical::StreamPipelineOp::Grep { plan }, ..] => {
                let access = self.substring_grep(pipeline.access(), plan)?;
                stream_of(access, pipeline.ops())
            }
            [search @ logical::StreamPipelineOp::TextSearch { .. }, rest @ ..] => stream_of(
                super::search_domain::index_wide_search(pipeline.access(), search)?,
                rest,
            ),
            _ => None,
        }
    }

    /// Root-pipeline operators follow a complete stream, so their filters
    /// are behind a source and belong to index membership.
    fn root_pipeline_ops(
        &self,
        _pipeline: &logical::RootPipeline,
    ) -> Option<ir::AtLeast<logical::StreamPipelineOp, 1>> {
        None
    }
}

impl Rewrite<'_> {
    /// The property-index rewrite of a leading filter followed by `rest`,
    /// with its remaining leading residual, if any, moved into a substring
    /// filter; or the substring filter of the unchanged filter.
    fn leading_filter(
        &self,
        filter: &logical::AccessFilter,
        rest: &[logical::StreamPipelineOp],
    ) -> Option<logical::AccessStream> {
        let Some(stream) = required_index_access_filter(filter, self.indexes, self.planner_limits)
            .into_stream(rest)
        else {
            return match rest {
                [search @ logical::StreamPipelineOp::TextSearch { .. }, tail @ ..] => {
                    super::search_domain::index_wide_search_after_filter(
                        filter.access(),
                        filter.predicate(),
                        search,
                    )
                    .and_then(|access| stream_of(access, tail))
                }
                _ => None,
            }
            .or_else(|| self.substring_stream(filter.access(), filter.predicate(), rest));
        };
        let logical::AccessStream::Pipeline(pipeline) = &stream else {
            return Some(stream);
        };
        match pipeline.ops() {
            [logical::StreamPipelineOp::Filter { predicate }, tail @ ..] => match tail {
                [search @ logical::StreamPipelineOp::TextSearch { .. }, after_search @ ..] => {
                    super::search_domain::index_wide_search_after_filter(
                        pipeline.access(),
                        predicate,
                        search,
                    )
                    .and_then(|access| stream_of(access, after_search))
                }
                _ => None,
            }
            .or_else(|| self.substring_stream(pipeline.access(), predicate, tail))
            .or(Some(stream)),
            [search @ logical::StreamPipelineOp::TextSearch { .. }, tail @ ..] => {
                super::search_domain::index_wide_search(pipeline.access(), search)
                    .and_then(|access| stream_of(access, tail))
                    .or(Some(stream))
            }
            _ => Some(stream),
        }
    }

    /// `access` narrowed by the substring filter of `residual`, followed by
    /// `rest`, or `None` when no substring index serves it.
    ///
    /// A residual no substring index serves still joins the `matches`
    /// predicate of a grep step right behind it (`where(..).grep(..)`), as
    /// its last conjunct: the filter keeps the rows the residual keeps whose
    /// property the step matches, which are exactly the rows the step keeps,
    /// so the step still sees every row it keeps. The residual's own
    /// conjuncts come first, so a row they reject never reaches the pattern,
    /// as it never reached the step. The order changes no row, count or
    /// error (the step compiles its pattern even on empty input), only which
    /// conjunct runs first, so only the planner tests guard it.
    ///
    /// The step's pattern then runs twice on each matching row: the filter
    /// tests it, and the step matches it again for `$matches`. When the
    /// executor verifies the scope instead of reading candidates (a build not
    /// yet done, a drop or recreate, a write request, postings too dense to
    /// pay), that is every matching scope row the residual's own conjuncts
    /// keep, where the step alone ran it once on them without the index.
    /// Neither copy can go: without the conjunct the index has no grams to
    /// read and the filter's rows are no longer the rows its residual keeps,
    /// and without the step no row gets its matches. A leading grep step
    /// pays the same.
    fn substring_stream(
        &self,
        access: &logical::AccessPath,
        residual: &ir::PredicatePlan,
        rest: &[logical::StreamPipelineOp],
    ) -> Option<logical::AccessStream> {
        let narrowed = match (self.substring_filter(access, residual), rest) {
            (Some(narrowed), _) => narrowed,
            (None, [logical::StreamPipelineOp::Grep { plan }, ..]) => {
                let joined = ir::PredicatePlan::new(helix_ast::expr::Predicate::and(vec![
                    residual.predicate().clone(),
                    self.grep_matches(access, plan)?,
                ]))
                .ok()?;
                self.substring_filter(access, &joined)?
            }
            (None, _) => return None,
        };
        stream_of(narrowed, rest)
    }

    /// `access` narrowed by the substring filter of `residual`, or `None`
    /// when no conjunct of it reads a substring index of the source's label
    /// or the source cannot scope one.
    fn substring_filter(
        &self,
        access: &logical::AccessPath,
        residual: &ir::PredicatePlan,
    ) -> Option<logical::AccessPath> {
        match access {
            logical::AccessPath::Node(path) => ir::SubstringFilterPlan::derive(
                path.source().clone(),
                residual.clone(),
                self.indexes,
            )
            .and_then(|filter| {
                ir::NodeAccessSourcePlan::new(ir::NodeAccessPlan::SubstringFilter(filter))
            })
            .map(|source| logical::AccessPath::Node(logical::NodeAccessPath::new(source))),
            logical::AccessPath::Edge(path) => ir::SubstringFilterPlan::derive(
                path.source().clone(),
                residual.clone(),
                self.indexes,
            )
            .and_then(|filter| {
                ir::EdgeAccessSourcePlan::new(ir::EdgeAccessPlan::SubstringFilter(filter))
            })
            .map(|source| logical::AccessPath::Edge(logical::EdgeAccessPath::new(source))),
        }
    }

    /// The substring filter of a grep step's own `matches` predicate over
    /// `access`, when the step's label and element kind are the source's.
    /// Every row the step keeps has a String `property` with a match, which
    /// is what `matches` accepts, so the step still sees every row it keeps.
    fn substring_grep(
        &self,
        access: &logical::AccessPath,
        plan: &ir::GrepPlan,
    ) -> Option<logical::AccessPath> {
        let residual = ir::PredicatePlan::new(self.grep_matches(access, plan)?).ok()?;
        self.substring_filter(access, &residual)
    }

    /// The `matches` predicate a grep step's kept rows satisfy, when the
    /// step's label and element kind are those of `access`.
    fn grep_matches(
        &self,
        access: &logical::AccessPath,
        plan: &ir::GrepPlan,
    ) -> Option<helix_ast::expr::Predicate> {
        let label = match access {
            logical::AccessPath::Node(path) => (plan.element == catalog::ElementKind::Node)
                .then(|| ir::SubstringScope::substring_scope_label(path.source()))??,
            logical::AccessPath::Edge(path) => (plan.element == catalog::ElementKind::Edge)
                .then(|| ir::SubstringScope::substring_scope_label(path.source()))??,
        };
        if *label != plan.label {
            return None;
        }
        let text = match &plan.pattern.text {
            ir::GrepPatternText::Text(text) => helix_ast::value::PropertyInput::Value(
                helix_ast::value::PropertyValue::String(text.clone()),
            ),
            ir::GrepPatternText::Expr(expr) => {
                helix_ast::value::PropertyInput::Expr(expr.expr().clone())
            }
        };
        let case_insensitive = plan.pattern.case_insensitive;
        let pattern = match plan.pattern.kind {
            ir::GrepPatternKind::Literal => helix_ast::grep::GrepPattern::Literal {
                text,
                case_insensitive,
            },
            ir::GrepPatternKind::Regex => helix_ast::grep::GrepPattern::Regex {
                text,
                case_insensitive,
            },
        };
        Some(helix_ast::expr::Predicate::Matches {
            value: helix_ast::expr::Expr::prop(plan.property.as_ref()),
            pattern,
        })
    }
}

/// `access` followed by `rest`: a bare path when nothing follows, or `None`
/// when the operators cannot follow it.
fn stream_of(
    access: logical::AccessPath,
    rest: &[logical::StreamPipelineOp],
) -> Option<logical::AccessStream> {
    match ir::AtLeast::<_, 1>::try_from_vec(rest.to_vec()) {
        Some(ops) => logical::AccessPipeline::new(access, ops).map(logical::AccessStream::Pipeline),
        None => Some(logical::AccessStream::Path(access)),
    }
}
