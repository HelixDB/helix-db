//! Grep: a row-preserving exact-text or regex filter.
//!
//! Contract:
//!
//! - Rows keep their input order, duplicates, paths, bindings, sacks and
//!   annotations (such as `$score` and `$distance`). A row is kept when its
//!   element carries the plan's label and a String value of the plan's
//!   property with at least one match. Rows of another label, and missing,
//!   null or non-string values, are dropped, as `Contains` drops them.
//! - Kept rows gain `$match_count` (I64, saturating at
//!   [`helix_grep::MAX_COUNT_PER_VALUE`]) and `$matches`: an array of
//!   `{start, end, text}` objects for the first
//!   [`helix_grep::MAX_SPANS_PER_VALUE`] matches, with half-open code-point
//!   offsets. A binding made before grep snapshots the row without them, so
//!   bind after grep to project them.
//! - A row of the other element kind, or without a current element, is an
//!   error, as in traversal-scoped text search.
//! - The pattern is resolved once per step execution and compiled once per
//!   request: the request's [`GrepMatchers`](super::GrepMatchers) cache is
//!   shared with `matches` filters, so a grep inside a branch that runs per
//!   parent row, and every batch of one step, reuse one matcher and its warm
//!   search caches. Text supplied by an expression is evaluated then, and an
//!   invalid pattern fails with `invalid_grep_pattern` even when the input is
//!   empty.
//! - Records are read with one multi-get per batch of rows, and the regex scan
//!   runs on the blocking pool so a long value or pathological pattern never
//!   stalls an async worker. Dispatch scans batches of
//!   [`RECORD_BATCH_ROWS`](super::RECORD_BATCH_ROWS); a pull cursor starts at
//!   [`FIRST_PULL_BATCH_ROWS`] and doubles, so a small downstream limit reads
//!   few records.

use std::collections::BTreeMap;

use super::eval::RowValueResolver;
use super::*;

/// Rows a pull cursor verifies before its first kept row.
const FIRST_PULL_BATCH_ROWS: usize = 16;

/// Pull state of one grep cursor: the compiled matcher and the kept rows of
/// the last verified batch.
pub(in crate::execution::interpreter) struct GrepBatches<'p> {
    plan: &'p ir::GrepPlan,
    matcher: Option<std::sync::Arc<helix_grep::Matcher>>,
    kept: std::vec::IntoIter<ExecutionRow>,
    batch_rows: usize,
}

impl<'p> GrepBatches<'p> {
    pub(in crate::execution::interpreter) fn new(plan: &'p ir::GrepPlan) -> Self {
        Self {
            plan,
            matcher: None,
            kept: Vec::new().into_iter(),
            batch_rows: FIRST_PULL_BATCH_ROWS,
        }
    }

    /// The next kept row of the last verified batch.
    pub(in crate::execution::interpreter) fn next_kept(&mut self) -> Option<ExecutionRow> {
        self.kept.next()
    }

    /// Input rows the next batch should hold.
    pub(in crate::execution::interpreter) fn batch_rows(&self) -> usize {
        self.batch_rows
    }

    /// Verify one batch of input rows, compiling the pattern on first use,
    /// and grow the next batch.
    pub(in crate::execution::interpreter) async fn verify(
        &mut self,
        ctx: &ExecutionContext<'_>,
        rows: Vec<ExecutionRow>,
    ) -> Result<()> {
        let matcher = match self.matcher.take() {
            Some(matcher) => matcher,
            None => ctx.grep_matcher(self.plan).await?,
        };
        self.kept = ctx.grep_rows(rows, self.plan, &matcher).await?.into_iter();
        self.matcher = Some(matcher);
        self.batch_rows = self.batch_rows.saturating_mul(2).min(RECORD_BATCH_ROWS);
        Ok(())
    }
}

impl<'db> ExecutionContext<'db> {
    pub(in crate::execution::interpreter) async fn grep(
        &self,
        input: ExecutionValue,
        plan: &ir::GrepPlan,
    ) -> Result<ExecutionValue> {
        let rows = self.stream_rows(input, "grep")?;
        let matcher = self.grep_matcher(plan).await?;
        let mut kept = Vec::new();
        let mut rows = rows.into_iter();
        loop {
            let batch = rows.by_ref().take(RECORD_BATCH_ROWS).collect::<Vec<_>>();
            if batch.is_empty() {
                return Ok(ExecutionValue::Stream(kept));
            }
            kept.extend(self.grep_rows(batch, plan, &matcher).await?);
        }
    }

    /// The plan's compiled pattern, evaluating runtime text first.
    async fn grep_matcher(
        &self,
        plan: &ir::GrepPlan,
    ) -> Result<std::sync::Arc<helix_grep::Matcher>> {
        let evaluated;
        let text = match &plan.pattern.text {
            ir::GrepPatternText::Text(text) => text.as_str(),
            ir::GrepPatternText::Expr(expr) => {
                let value = self
                    .eval_expr_plan(&ExecutionRow::empty(), expr.expression_plan())
                    .await?;
                let DbPropertyValue::String(text) = value else {
                    return Err(HelixDbError::InvalidGrepPattern(format!(
                        "pattern expression must evaluate to a string, got {value:?}"
                    )));
                };
                evaluated = text;
                evaluated.as_str()
            }
        };
        self.grep_matchers.search(helix_grep::Pattern {
            kind: plan.pattern.kind.into(),
            text,
            case_insensitive: plan.pattern.case_insensitive,
        })
    }

    /// Keep the rows of one batch whose value matches, annotated, in order.
    async fn grep_rows(
        &self,
        rows: Vec<ExecutionRow>,
        plan: &ir::GrepPlan,
        matcher: &std::sync::Arc<helix_grep::Matcher>,
    ) -> Result<Vec<ExecutionRow>> {
        rows.iter()
            .try_for_each(|row| match (plan.element, row.current.as_ref()) {
                (helix_planner::catalog::ElementKind::Node, Some(ElementRef::Node(_)))
                | (helix_planner::catalog::ElementKind::Edge, Some(ElementRef::Edge(_))) => Ok(()),
                (_, None) => Err(HelixDbError::Query(
                    "grep expected rows with a current graph element".to_string(),
                )),
                (helix_planner::catalog::ElementKind::Node, Some(ElementRef::Edge(_)))
                | (helix_planner::catalog::ElementKind::Edge, Some(ElementRef::Node(_))) => {
                    Err(HelixDbError::Query(format!(
                        "grep over {} rows received a row of the other element kind",
                        plan.element
                    )))
                }
            })?;
        let label = ir::NonEmptyString::from_static("$label");
        let mut resolver = RowValueResolver::new(self);
        resolver
            .prefetch_rows(&rows, &[&label, &plan.property])
            .await?;
        let mut texts = Vec::new();
        for (index, row) in rows.iter().enumerate() {
            let Some(DbPropertyValue::String(row_label)) =
                resolver.row_property(row, &label).await?
            else {
                continue;
            };
            if row_label != plan.label.as_ref() {
                continue;
            }
            let Some(DbPropertyValue::String(text)) =
                resolver.row_property(row, &plan.property).await?
            else {
                continue;
            };
            texts.push((index, text));
        }
        drop(resolver);
        if texts.is_empty() {
            return Ok(Vec::new());
        }
        // Share the matcher rather than cloning it: a cloned regex starts with
        // empty search caches.
        let matcher = std::sync::Arc::clone(matcher);
        let scans = crate::execution_control::run_blocking(&self.execution_control, move |probe| {
            texts
                .into_iter()
                .map(|(index, text)| {
                    probe.check()?;
                    // Checked again before each search: one search can rescan
                    // the rest of a long value.
                    Ok((
                        index,
                        matcher.scan_checked(
                            &text,
                            helix_grep::MAX_SPANS_PER_VALUE,
                            helix_grep::MAX_COUNT_PER_VALUE,
                            || probe.check(),
                        )?,
                    ))
                })
                .filter(|scan| !matches!(scan, Ok((_, scan)) if scan.count == 0))
                .collect::<Result<Vec<_>>>()
        })
        .await?;
        let match_count = ir::NonEmptyString::from_static("$match_count");
        let matches = ir::NonEmptyString::from_static("$matches");
        let mut rows = rows.into_iter().map(Some).collect::<Vec<_>>();
        Ok(scans
            .into_iter()
            .map(|(index, scan)| {
                let mut row = rows[index]
                    .take()
                    .expect("each row is scanned at most once");
                row.virtual_properties.insert(
                    match_count.clone(),
                    DbPropertyValue::I64(i64::try_from(scan.count).unwrap_or(i64::MAX)),
                );
                row.virtual_properties.insert(
                    matches.clone(),
                    DbPropertyValue::Array(
                        scan.spans
                            .into_iter()
                            .map(|span| {
                                DbPropertyValue::Object(BTreeMap::from([
                                    (
                                        "start".to_string(),
                                        DbPropertyValue::I64(
                                            i64::try_from(span.start).unwrap_or(i64::MAX),
                                        ),
                                    ),
                                    (
                                        "end".to_string(),
                                        DbPropertyValue::I64(
                                            i64::try_from(span.end).unwrap_or(i64::MAX),
                                        ),
                                    ),
                                    ("text".to_string(), DbPropertyValue::String(span.text)),
                                ]))
                            })
                            .collect(),
                    ),
                );
                row
            })
            .collect())
    }
}
