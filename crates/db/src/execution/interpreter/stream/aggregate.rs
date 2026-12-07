//! Runtime aggregate execution contracts.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use helix_ast::traversal::AggregateFunction;

use crate::error::{EvaluationError, NumericAggregate};

use super::values::scalar_items;
use super::*;

/// Group identity is storage total order: CanonicalNumber for numerics, typed
/// otherwise. Display strings are not an identity. The key owns the emitted value.
struct GroupKey(DbPropertyValue);

impl PartialEq for GroupKey {
    fn eq(&self, other: &Self) -> bool {
        self.0.total_order(&other.0) == Ordering::Equal
    }
}

impl Eq for GroupKey {}

impl PartialOrd for GroupKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for GroupKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_order(&other.0)
    }
}

impl<'db> ExecutionContext<'db> {
    pub(in crate::execution::interpreter) async fn aggregate(
        &mut self,
        input: ExecutionValue,
        aggregate: &ir::AggregatePlan,
    ) -> Result<ExecutionValue> {
        let rows = match input {
            ExecutionValue::Stream(rows) => rows,
            ExecutionValue::FoldedStream(_) => {
                return Err(HelixDbError::Query(
                    "aggregate expected stream input, got folded stream; use unfold first"
                        .to_string(),
                ));
            }
            value @ (ExecutionValue::Count(_)
            | ExecutionValue::Bool(_)
            | ExecutionValue::Scalars(_)) => {
                return aggregate_scalar_items(value, aggregate);
            }
            ExecutionValue::IndexDdlReceipt(_) | ExecutionValue::IndexOperationStatus(_) => {
                return Err(HelixDbError::Query(
                    "aggregate cannot consume an index lifecycle value".to_string(),
                ));
            }
        };
        match aggregate {
            ir::AggregatePlan::Group(property) => {
                let mut groups = BTreeMap::<GroupKey, Vec<i64>>::new();
                for batch in rows.chunks(RECORD_BATCH_ROWS) {
                    let mut resolver = eval::RowValueResolver::new(self);
                    // An empty row fails the query, so rows after it are never read.
                    let readable = batch
                        .split(|row| row.current.is_none())
                        .next()
                        .unwrap_or_default();
                    resolver.prefetch_rows(readable, &[property]).await?;
                    for row in batch {
                        self.check_execution_deadline()?;
                        let element_id = row
                            .current
                            .as_ref()
                            .ok_or_else(|| {
                                HelixDbError::Query(
                                    "group expected element stream input, got empty row"
                                        .to_string(),
                                )
                            })?
                            .id()
                            .try_into()
                            .unwrap_or(i64::MAX);
                        let value = resolver
                            .row_property(row, property)
                            .await?
                            .unwrap_or(DbPropertyValue::Null);
                        groups.entry(GroupKey(value)).or_default().push(element_id);
                    }
                }
                Ok(ExecutionValue::Scalars(
                    groups
                        .into_iter()
                        .map(|(GroupKey(value), ids)| {
                            ExecutionScalar::Object(BTreeMap::from([
                                (property.as_ref().to_string(), value),
                                ("count".to_string(), DbPropertyValue::I64(ids.len() as i64)),
                                ("ids".to_string(), DbPropertyValue::I64Array(ids)),
                            ]))
                        })
                        .collect(),
                ))
            }
            ir::AggregatePlan::GroupCount(property) => {
                let mut groups = BTreeMap::<GroupKey, i64>::new();
                for batch in rows.chunks(RECORD_BATCH_ROWS) {
                    let mut resolver = eval::RowValueResolver::new(self);
                    // An empty row fails the query, so rows after it are never read.
                    let readable = batch
                        .split(|row| row.current.is_none())
                        .next()
                        .unwrap_or_default();
                    resolver.prefetch_rows(readable, &[property]).await?;
                    for row in batch {
                        self.check_execution_deadline()?;
                        if row.current.is_none() {
                            return Err(HelixDbError::Query(
                                "groupCount expected element stream input, got empty row"
                                    .to_string(),
                            ));
                        }
                        let value = resolver
                            .row_property(row, property)
                            .await?
                            .unwrap_or(DbPropertyValue::Null);
                        *groups.entry(GroupKey(value)).or_default() += 1;
                    }
                }
                Ok(ExecutionValue::Scalars(
                    groups
                        .into_iter()
                        .map(|(GroupKey(value), count)| {
                            ExecutionScalar::Object(BTreeMap::from([
                                (property.as_ref().to_string(), value),
                                ("count".to_string(), DbPropertyValue::I64(count)),
                            ]))
                        })
                        .collect(),
                ))
            }
            ir::AggregatePlan::AggregateBy { function, property } => {
                self.aggregate_by(rows, *function, property).await
            }
        }
    }

    async fn aggregate_by(
        &self,
        rows: Vec<ExecutionRow>,
        function: AggregateFunction,
        property: &ir::NonEmptyString,
    ) -> Result<ExecutionValue> {
        let mut values = Vec::new();
        // A stored infinity or NaN fails every function that reads the
        // values, so `Min` and `Max` cannot skip a NaN that `Sum` and `Mean`
        // would fail on; `Count` only counts it. The first one ends the scan.
        let mut non_finite_input = false;
        'rows: for batch in rows.chunks(RECORD_BATCH_ROWS) {
            let mut resolver = eval::RowValueResolver::new(self);
            // An empty row fails the query, so rows after it are never read.
            let readable = batch
                .split(|row| row.current.is_none())
                .next()
                .unwrap_or_default();
            resolver.prefetch_rows(readable, &[property]).await?;
            for row in batch {
                self.check_execution_deadline()?;
                if row.current.is_none() {
                    return Err(HelixDbError::Query(
                        "aggregateBy expected element stream input, got empty row".to_string(),
                    ));
                }
                let Some(value) = resolver.row_property(row, property).await? else {
                    continue;
                };
                let Some(value) = aggregate_numeric_value(&value) else {
                    continue;
                };
                if !value.is_finite() && function != AggregateFunction::Count {
                    non_finite_input = true;
                    break 'rows;
                }
                values.push(value);
            }
        }
        let finite_inputs = |function| {
            if non_finite_input {
                Err(EvaluationError::NonFiniteAggregateInput { function })
            } else {
                Ok(())
            }
        };
        let value = match function {
            AggregateFunction::Count => values.len() as f64,
            AggregateFunction::Sum => {
                finite_inputs(NumericAggregate::Sum)?;
                let sum = values.iter().sum::<f64>();
                // As for arithmetic, a native response cannot carry the
                // infinity a sum past the `f64` range would give.
                if !sum.is_finite() {
                    return Err(EvaluationError::AggregateSumOverflow.into());
                }
                sum
            }
            AggregateFunction::Min => {
                finite_inputs(NumericAggregate::Min)?;
                values.into_iter().reduce(f64::min).unwrap_or(0.0)
            }
            AggregateFunction::Max => {
                finite_inputs(NumericAggregate::Max)?;
                values.into_iter().reduce(f64::max).unwrap_or(0.0)
            }
            AggregateFunction::Mean => {
                finite_inputs(NumericAggregate::Mean)?;
                finite_mean(&values)
            }
        };
        Ok(ExecutionValue::Scalars(vec![ExecutionScalar::Object(
            BTreeMap::from([(
                format!("{}_{function:?}", property.as_ref()),
                DbPropertyValue::F64(value),
            )]),
        )]))
    }
}

/// Mean of finite `values`, `0.0` when empty. The mean lies between the
/// smallest and largest value, so it is finite even when their sum passes the
/// `f64` range; only then is each value divided by the count before summing.
/// The direct `sum / count` stays the result whenever it is finite, so a mean
/// that never overflowed keeps its exact bits.
///
/// Dividing first can round a total of values near `f64::MAX` just past the
/// range, so the fallback clamps to it, as Cypher's `avg` does.
fn finite_mean(values: &[f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    let count = values.len() as f64;
    let mean = values.iter().sum::<f64>() / count;
    if mean.is_finite() {
        return mean;
    }
    let mean = values
        .iter()
        .map(|value| value / count)
        .sum::<f64>()
        .clamp(-f64::MAX, f64::MAX);
    assert!(mean.is_finite(), "mean of finite values is finite");
    mean
}

fn aggregate_numeric_value(value: &DbPropertyValue) -> Option<f64> {
    match value {
        DbPropertyValue::I64(value) => Some(*value as f64),
        DbPropertyValue::F64(value) | DbPropertyValue::F32(value) => Some(*value),
        // Rust's float parser also accepts text such as `NaN`, `inf` and
        // `1e400`, none of which is a numeric string, so a non-finite parse is
        // skipped like any other non-numeric text instead of failing the query.
        DbPropertyValue::String(value) => {
            value.parse().ok().filter(|value: &f64| value.is_finite())
        }
        DbPropertyValue::Null
        | DbPropertyValue::Bool(_)
        | DbPropertyValue::DateTime(_)
        | DbPropertyValue::Bytes(_)
        | DbPropertyValue::I64Array(_)
        | DbPropertyValue::F64Array(_)
        | DbPropertyValue::F32Array(_)
        | DbPropertyValue::StringArray(_)
        | DbPropertyValue::Array(_)
        | DbPropertyValue::Object(_)
        | DbPropertyValue::DateTimeArray(_) => None,
    }
}

fn aggregate_scalar_items(
    value: ExecutionValue,
    aggregate: &ir::AggregatePlan,
) -> Result<ExecutionValue> {
    let values = scalar_items(value);
    match aggregate {
        ir::AggregatePlan::AggregateBy {
            function: AggregateFunction::Count,
            ..
        } => Ok(ExecutionValue::Count(values.len())),
        ir::AggregatePlan::Group(_)
        | ir::AggregatePlan::GroupCount(_)
        | ir::AggregatePlan::AggregateBy { .. } => Err(HelixDbError::Query(format!(
            "aggregate {aggregate:?} expected element stream input, got scalar terminal input"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use helix_ast::traversal::AggregateFunction;
    use helix_planner::context::ParamBindings;

    use super::super::super::test_support;
    use super::*;

    #[test]
    fn scalar_aggregate_contract_accepts_count_only() {
        let value = ExecutionValue::Scalars(vec![
            ExecutionScalar::Value(DbPropertyValue::I64(1)),
            ExecutionScalar::Value(DbPropertyValue::I64(2)),
        ]);

        assert_eq!(
            aggregate_scalar_items(
                value.clone(),
                &ir::AggregatePlan::AggregateBy {
                    function: AggregateFunction::Count,
                    property: ir::NonEmptyString::new("score").expect("valid property"),
                },
            )
            .unwrap(),
            ExecutionValue::Count(2)
        );
        assert!(aggregate_scalar_items(
            value,
            &ir::AggregatePlan::AggregateBy {
                function: AggregateFunction::Sum,
                property: ir::NonEmptyString::new("score").expect("valid property"),
            },
        )
        .unwrap_err()
        .to_string()
        .contains("expected element stream input"));
    }

    #[tokio::test]
    async fn aggregate_dispatch_rejects_folded_and_empty_element_rows() {
        let db = test_support::open_db("aggregate-shape-contracts").await;
        let mut context = ExecutionContext::new(&db, ParamBindings::default());
        let property = ir::NonEmptyString::new("score").unwrap();

        assert!(matches!(
            context
                .aggregate(
                    ExecutionValue::FoldedStream(FoldedStream::new(Vec::new())),
                    &ir::AggregatePlan::Group(property.clone()),
                )
                .await,
            Err(HelixDbError::Query(message)) if message.contains("folded stream")
        ));
        assert_eq!(
            context
                .aggregate(
                    ExecutionValue::Count(7),
                    &ir::AggregatePlan::AggregateBy {
                        function: AggregateFunction::Count,
                        property: property.clone(),
                    },
                )
                .await
                .unwrap(),
            ExecutionValue::Count(1)
        );

        for aggregate in [
            ir::AggregatePlan::Group(property.clone()),
            ir::AggregatePlan::GroupCount(property.clone()),
            ir::AggregatePlan::AggregateBy {
                function: AggregateFunction::Mean,
                property,
            },
        ] {
            assert!(matches!(
                context
                    .aggregate(
                        ExecutionValue::Stream(vec![ExecutionRow::empty()]),
                        &aggregate,
                    )
                    .await,
                Err(HelixDbError::Query(message)) if message.contains("empty row")
            ));
        }
    }

    #[test]
    fn aggregate_numeric_values_cover_finite_numeric_strings_and_rejected_shapes() {
        assert_eq!(aggregate_numeric_value(&DbPropertyValue::I64(7)), Some(7.0));
        assert_eq!(
            aggregate_numeric_value(&DbPropertyValue::F64(1.5)),
            Some(1.5)
        );
        assert_eq!(
            aggregate_numeric_value(&DbPropertyValue::F32(2.5)),
            Some(2.5)
        );
        assert_eq!(
            aggregate_numeric_value(&DbPropertyValue::String("3.5".to_string())),
            Some(3.5)
        );
        for text in [
            "invalid",
            "NaN",
            "nan",
            "inf",
            "-inf",
            "Infinity",
            "+infinity",
            "1e400",
        ] {
            assert_eq!(
                aggregate_numeric_value(&DbPropertyValue::String(text.to_string())),
                None,
                "{text}"
            );
        }
        assert_eq!(
            aggregate_numeric_value(&DbPropertyValue::String("-1e308".to_string())),
            Some(-1e308)
        );
        assert_eq!(
            aggregate_numeric_value(&DbPropertyValue::Object(BTreeMap::new())),
            None
        );
    }

    /// A mean of finite values is finite even when their sum overflows, in
    /// any order, and a mean whose sum fits keeps the bits of `sum / count`.
    #[test]
    fn finite_mean_never_overflows_and_keeps_direct_results() {
        assert_eq!(finite_mean(&[]), 0.0);
        for values in [
            vec![1.0, 2.0, 4.0],
            vec![0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7],
            vec![-3.5, 1e-300, 7.25, 1e300],
            vec![f64::MAX, -f64::MAX],
        ] {
            let direct = values.iter().sum::<f64>() / values.len() as f64;
            assert_eq!(
                finite_mean(&values).to_bits(),
                direct.to_bits(),
                "{values:?}"
            );
        }
        for (values, expected) in [
            (vec![1e308, 1e308], 1e308),
            (vec![-1e308, -1e308], -1e308),
            (vec![f64::MAX; 3], f64::MAX),
            (vec![f64::MAX; 1000], f64::MAX),
            (vec![1e308, 1e308, -1e308], 1e308 / 3.0),
            (vec![1e308, -1e308, 1e308], 1e308 / 3.0),
            (vec![-1e308, 1e308, 1e308], 1e308 / 3.0),
        ] {
            let mean = finite_mean(&values);
            assert!(
                (mean - expected).abs() <= expected.abs() * 1e-15,
                "{values:?}: {mean} != {expected}"
            );
        }
    }
}
