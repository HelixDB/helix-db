//! Streaming `AggregateFold` accumulation.
//!
//! One pass over the input rows with O(groups) state: a fixed-size
//! accumulator per group (Welford's update for the variance) and, when rows
//! must be deduplicated, one 128-bit hash per `(group, element...)` pair.
//! Neither the rows nor their values are retained. Every structure that grows
//! with the data is charged against [`FoldLimits`] before it grows, so a fold
//! that would exceed a limit stops and reports it instead.
//!
//! Hash identity: two distinct pairs collide with probability about 2^-128
//! each, so the pair set may be treated as exact.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BinaryHeap};

use helix_ast::traversal::{FoldFn, Top};

use super::*;

/// Bytes charged per group: the accumulator, its key and map node.
const GROUP_BYTES: u64 = (size_of::<Stats>() + size_of::<Key>() + size_of::<u32>() + 48) as u64;
/// Bytes charged per deduplication pair: the hash plus hash table control
/// bytes at its worst steady-state load. Growth transients (the table briefly
/// holds old and new storage while it doubles) are not charged.
const PAIR_BYTES: u64 = 32;
/// Group id of rows whose group key is absent.
const NO_GROUP: u32 = u32::MAX;

/// Group identity is storage total order, so `1` and `1.0` are one group.
struct Key(DbPropertyValue);

impl PartialEq for Key {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Key {}

impl PartialOrd for Key {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Key {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_order(&other.0)
    }
}

/// Heap bytes owned by a group key, beyond its inline size.
fn key_heap_bytes(value: &DbPropertyValue) -> u64 {
    (match value {
        DbPropertyValue::String(text) => text.len(),
        DbPropertyValue::Bytes(bytes) => bytes.len(),
        DbPropertyValue::I64Array(values) | DbPropertyValue::DateTimeArray(values) => {
            values.len() * size_of::<i64>()
        }
        DbPropertyValue::F64Array(values) => values.len() * size_of::<f64>(),
        DbPropertyValue::F32Array(values) => values.len() * size_of::<f32>(),
        DbPropertyValue::StringArray(values) => values
            .iter()
            .map(|text| text.len() + size_of::<String>())
            .sum(),
        DbPropertyValue::Array(values) => values
            .iter()
            .map(|value| key_heap_bytes(value) as usize + size_of::<DbPropertyValue>())
            .sum(),
        DbPropertyValue::Object(fields) => fields
            .iter()
            .map(|(name, value)| {
                name.len() + key_heap_bytes(value) as usize + size_of::<DbPropertyValue>()
            })
            .sum(),
        DbPropertyValue::Null
        | DbPropertyValue::Bool(_)
        | DbPropertyValue::I64(_)
        | DbPropertyValue::DateTime(_)
        | DbPropertyValue::F64(_)
        | DbPropertyValue::F32(_) => 0,
    }) as u64
}

/// What one group (or the total) has seen.
#[derive(Clone, Copy)]
struct Stats {
    /// Rows, eligible or not.
    rows: u64,
    /// Rows no function reads.
    skipped: u64,
    /// Rows the functions read.
    n: u64,
    sum: f64,
    mean: f64,
    /// Sum of squared deviations from the mean.
    m2: f64,
    min: f64,
    max: f64,
}

impl Stats {
    fn new() -> Self {
        Self {
            rows: 0,
            skipped: 0,
            n: 0,
            sum: 0.0,
            mean: 0.0,
            m2: 0.0,
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
        }
    }

    /// Accumulate one eligible (finite) measure. Fails when a running figure
    /// leaves the finite range, since no honest answer remains.
    fn read(&mut self, x: f64) -> Result<()> {
        self.n += 1;
        self.sum += x;
        let delta = x - self.mean;
        self.mean += delta / self.n as f64;
        self.m2 += delta * (x - self.mean);
        self.min = self.min.min(x);
        self.max = self.max.max(x);
        if self.sum.is_finite() && self.mean.is_finite() && self.m2.is_finite() {
            return Ok(());
        }
        Err(HelixDbError::Query(
            "aggregate fold overflows f64; narrow the measure or the input".into(),
        ))
    }

    fn value(&self, function: FoldFn) -> DbPropertyValue {
        let present = |value: f64, enough: bool| {
            if enough {
                DbPropertyValue::F64(value)
            } else {
                DbPropertyValue::Null
            }
        };
        match function {
            FoldFn::Count => DbPropertyValue::I64(i64::try_from(self.n).unwrap_or(i64::MAX)),
            FoldFn::Sum => DbPropertyValue::F64(self.sum),
            FoldFn::Mean => present(self.mean, self.n >= 1),
            FoldFn::Min => present(self.min, self.n >= 1),
            FoldFn::Max => present(self.max, self.n >= 1),
            FoldFn::VarSamp => present(self.m2 / (self.n.max(2) - 1) as f64, self.n >= 2),
        }
    }

    fn object(&self, functions: &[FoldFn], key: Option<&DbPropertyValue>) -> DbPropertyValue {
        let count = |count: u64| DbPropertyValue::I64(i64::try_from(count).unwrap_or(i64::MAX));
        let mut object = BTreeMap::from([
            (
                "values".to_owned(),
                DbPropertyValue::Array(
                    functions
                        .iter()
                        .map(|&function| self.value(function))
                        .collect(),
                ),
            ),
            ("count".to_owned(), count(self.rows)),
            ("skipped".to_owned(), count(self.skipped)),
        ]);
        if let Some(key) = key {
            object.insert("key".to_owned(), key.clone());
        }
        DbPropertyValue::Object(object)
    }
}

/// How one row's measure counts.
enum Measured {
    /// A finite number every function reads.
    Number(f64),
    /// Present, and only counted.
    Present,
    /// Absent or ineligible: the row is skipped.
    Skipped,
}

/// The limit a fold ran into, with the count it had reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::execution::interpreter) enum TooBroad {
    /// Groups held when the fold stopped.
    Groups(u64),
    /// Deduplication pairs held when the fold stopped.
    Pairs(u64),
}

/// A fold in progress over `plan`.
pub(in crate::execution::interpreter) struct Fold<'p> {
    plan: &'p ir::FoldPlan,
    /// Whether any function reads the measure as a number.
    numeric: bool,
    groups: BTreeMap<Key, (u32, Stats)>,
    total: Stats,
    pairs: foldhash::HashSet<u128>,
    bytes: u64,
}

impl<'p> Fold<'p> {
    pub(in crate::execution::interpreter) fn new(plan: &'p ir::FoldPlan) -> Self {
        Self {
            plan,
            numeric: plan
                .functions()
                .iter()
                .any(|function| *function != FoldFn::Count),
            groups: BTreeMap::new(),
            total: Stats::new(),
            pairs: foldhash::HashSet::default(),
            bytes: 0,
        }
    }

    /// Fold one row. `Err` is a query failure; `Ok(Some(_))` means a limit
    /// stopped the fold and no more rows should be read.
    pub(in crate::execution::interpreter) async fn add(
        &mut self,
        ctx: &ExecutionContext<'_>,
        row: &ExecutionRow,
    ) -> Result<Option<TooBroad>> {
        let plan = self.plan;
        let limits = plan.limits();
        let mut resolver = eval::RowValueResolver::new(ctx);

        let key = match plan.group() {
            None => None,
            Some(group) => {
                let value = match group {
                    ir::FoldGroupKey::ElementProp(prop) => resolver.row_property(row, prop).await?,
                    ir::FoldGroupKey::BindingProp { binding, prop } => {
                        binding_property(&mut resolver, row, binding, prop).await?
                    }
                    ir::FoldGroupKey::ElementId => row.current.as_ref().map(|element| {
                        DbPropertyValue::I64(element.id().try_into().unwrap_or(i64::MAX))
                    }),
                    ir::FoldGroupKey::Expr(expr) => Some(
                        Box::pin(ctx.eval_resolved(row, expr.resolved(), &mut resolver)).await?,
                    ),
                };
                // Null, missing and NaN are not keys.
                Some(value.filter(|value| match value {
                    DbPropertyValue::Null => false,
                    DbPropertyValue::F64(number) | DbPropertyValue::F32(number) => !number.is_nan(),
                    DbPropertyValue::Bool(_)
                    | DbPropertyValue::I64(_)
                    | DbPropertyValue::DateTime(_)
                    | DbPropertyValue::String(_)
                    | DbPropertyValue::Bytes(_)
                    | DbPropertyValue::I64Array(_)
                    | DbPropertyValue::F64Array(_)
                    | DbPropertyValue::F32Array(_)
                    | DbPropertyValue::StringArray(_)
                    | DbPropertyValue::Array(_)
                    | DbPropertyValue::Object(_)
                    | DbPropertyValue::DateTimeArray(_) => true,
                }))
            }
        };
        let key = key.map(|key| key.map(Key));

        // Duplicate rows (the same elements reaching the same group by
        // another path) are not rows.
        let at = match plan.measure() {
            ir::FoldMeasure::Distinct { at } => Some(at),
            ir::FoldMeasure::Prop(_)
            | ir::FoldMeasure::BindingProp { .. }
            | ir::FoldMeasure::Expr(_) => None,
        };
        if at.is_some() || !plan.distinct_on().is_empty() {
            let group = match &key {
                None => 0,
                Some(None) => NO_GROUP,
                Some(Some(key)) => self.groups.get(key).map_or(
                    u32::try_from(self.groups.len()).unwrap_or(NO_GROUP - 1),
                    |(id, _)| *id,
                ),
            };
            let mut identity = Vec::with_capacity(4 + 9 * (plan.distinct_on().len() + 1));
            identity.extend_from_slice(&group.to_le_bytes());
            let elements = at
                .into_iter()
                .map(|target| match target {
                    ir::BindingTargetPlan::Current => row.current.as_ref(),
                    ir::BindingTargetPlan::Binding(name) => row.bindings.get(name),
                })
                .chain(plan.distinct_on().iter().map(|name| row.bindings.get(name)));
            for element in elements {
                match element {
                    Some(ElementRef::Node(id)) => {
                        identity.push(1);
                        identity.extend_from_slice(&id.to_le_bytes());
                    }
                    Some(ElementRef::Edge(id)) => {
                        identity.push(2);
                        identity.extend_from_slice(&id.to_le_bytes());
                    }
                    None => identity.push(0),
                }
            }
            let hash = xxhash_rust::xxh3::xxh3_128(&identity);
            if self.pairs.contains(&hash) {
                return Ok(None);
            }
            let pairs = self.pairs.len() as u64;
            if pairs >= limits.max_distinct || self.bytes + PAIR_BYTES > limits.max_bytes {
                return Ok(Some(TooBroad::Pairs(pairs)));
            }
            self.pairs.insert(hash);
            self.bytes += PAIR_BYTES;
        }

        let Some(key) = key.unwrap_or(Some(Key(DbPropertyValue::Null))) else {
            self.total.rows += 1;
            self.total.skipped += 1;
            return Ok(None);
        };

        let value = match plan.measure() {
            ir::FoldMeasure::Prop(prop) => resolver.row_property(row, prop).await?,
            ir::FoldMeasure::BindingProp { binding, prop } => {
                binding_property(&mut resolver, row, binding, prop).await?
            }
            ir::FoldMeasure::Expr(expr) => {
                Some(Box::pin(ctx.eval_resolved(row, expr.resolved(), &mut resolver)).await?)
            }
            ir::FoldMeasure::Distinct { .. } => at
                .and_then(|target| match target {
                    ir::BindingTargetPlan::Current => row.current.as_ref(),
                    ir::BindingTargetPlan::Binding(name) => row.bindings.get(name),
                })
                .map(|element| DbPropertyValue::I64(element.id().try_into().unwrap_or(i64::MAX))),
        };
        let measured = match value {
            None | Some(DbPropertyValue::Null) => Measured::Skipped,
            Some(_) if !self.numeric => Measured::Present,
            Some(DbPropertyValue::I64(number)) => Measured::Number(number as f64),
            Some(DbPropertyValue::F64(number) | DbPropertyValue::F32(number))
                if number.is_finite() =>
            {
                Measured::Number(number)
            }
            Some(_) => Measured::Skipped,
        };

        let stats = if plan.group().is_some() {
            let group_bytes = GROUP_BYTES + key_heap_bytes(&key.0);
            if !self.groups.contains_key(&key) {
                let groups = self.groups.len() as u64;
                if groups >= u64::from(limits.max_groups)
                    || self.bytes + group_bytes > limits.max_bytes
                {
                    return Ok(Some(TooBroad::Groups(groups)));
                }
                self.bytes += group_bytes;
            }
            let id = u32::try_from(self.groups.len()).unwrap_or(NO_GROUP - 1);
            Some(&mut self.groups.entry(key).or_insert((id, Stats::new())).1)
        } else {
            None
        };
        for stats in stats.into_iter().chain(Some(&mut self.total)) {
            stats.rows += 1;
            match measured {
                Measured::Number(number) => stats.read(number)?,
                Measured::Present => stats.n += 1,
                Measured::Skipped => stats.skipped += 1,
            }
        }
        Ok(None)
    }

    /// The answer: `{groups, total_groups, total}`, or the limit reached.
    pub(in crate::execution::interpreter) fn finish(
        self,
        too_broad: Option<TooBroad>,
    ) -> ExecutionScalar {
        if let Some(too_broad) = too_broad {
            let (kind, count) = match too_broad {
                TooBroad::Groups(count) => ("groups", count),
                TooBroad::Pairs(count) => ("pairs", count),
            };
            return ExecutionScalar::Object(BTreeMap::from([(
                "too_broad".to_owned(),
                DbPropertyValue::Object(BTreeMap::from([(
                    kind.to_owned(),
                    DbPropertyValue::I64(i64::try_from(count).unwrap_or(i64::MAX)),
                )])),
            )]));
        }
        let functions = self.plan.functions();
        let mut answer = BTreeMap::from([("total".to_owned(), self.total.object(functions, None))]);
        if self.plan.group().is_some() {
            let total_groups = self.groups.len();
            let kept = match self.plan.top() {
                None => self
                    .groups
                    .into_iter()
                    .map(|(key, (_, stats))| (key.0, stats))
                    .collect::<Vec<_>>(),
                Some(top) => top_groups(self.groups, top, functions),
            };
            answer.insert(
                "groups".to_owned(),
                DbPropertyValue::Array(
                    kept.iter()
                        .map(|(key, stats)| stats.object(functions, Some(key)))
                        .collect(),
                ),
            );
            answer.insert(
                "total_groups".to_owned(),
                DbPropertyValue::I64(i64::try_from(total_groups).unwrap_or(i64::MAX)),
            );
        }
        ExecutionScalar::Object(answer)
    }
}

/// A property of a row-local binding; `None` when the row never bound it.
async fn binding_property(
    resolver: &mut eval::RowValueResolver<'_, '_>,
    row: &ExecutionRow,
    binding: &ir::NonEmptyString,
    prop: &ir::NonEmptyString,
) -> Result<Option<DbPropertyValue>> {
    let Some(element) = row.bindings.get(binding) else {
        return Ok(None);
    };
    resolver
        .element_property(
            Some(element),
            row.binding_virtual_properties.get(binding),
            prop,
        )
        .await
}

/// A group ranked for the top-k heap: the greatest is the worst kept.
struct Ranked {
    value: Option<f64>,
    desc: bool,
    key: Key,
    stats: Stats,
}

impl Ranked {
    fn badness(&self, other: &Self) -> Ordering {
        // Null values rank worst in either direction; ties break on the key.
        match (self.value, other.value) {
            (None, None) => Ordering::Equal,
            (None, Some(_)) => Ordering::Greater,
            (Some(_), None) => Ordering::Less,
            (Some(left), Some(right)) if self.desc => right.total_cmp(&left),
            (Some(left), Some(right)) => left.total_cmp(&right),
        }
        .then_with(|| self.key.cmp(&other.key))
    }
}

impl PartialEq for Ranked {
    fn eq(&self, other: &Self) -> bool {
        self.badness(other) == Ordering::Equal
    }
}

impl Eq for Ranked {}

impl PartialOrd for Ranked {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Ranked {
    fn cmp(&self, other: &Self) -> Ordering {
        self.badness(other)
    }
}

/// The best `top.limit` groups by function `top.by`, best first. The heap
/// holds at most `limit` groups, so ranking adds O(limit) to O(groups).
fn top_groups(
    groups: BTreeMap<Key, (u32, Stats)>,
    top: Top,
    functions: &[FoldFn],
) -> Vec<(DbPropertyValue, Stats)> {
    let function = functions[usize::from(top.by)];
    let limit = top.limit as usize;
    let mut heap = BinaryHeap::with_capacity(limit.min(groups.len()) + 1);
    for (key, (_, stats)) in groups {
        let value = match stats.value(function) {
            DbPropertyValue::F64(value) => Some(value),
            DbPropertyValue::I64(value) => Some(value as f64),
            DbPropertyValue::Null
            | DbPropertyValue::Bool(_)
            | DbPropertyValue::DateTime(_)
            | DbPropertyValue::F32(_)
            | DbPropertyValue::String(_)
            | DbPropertyValue::Bytes(_)
            | DbPropertyValue::I64Array(_)
            | DbPropertyValue::F64Array(_)
            | DbPropertyValue::F32Array(_)
            | DbPropertyValue::StringArray(_)
            | DbPropertyValue::Array(_)
            | DbPropertyValue::Object(_)
            | DbPropertyValue::DateTimeArray(_) => None,
        };
        heap.push(Ranked {
            value,
            desc: top.desc,
            key,
            stats,
        });
        if heap.len() > limit {
            heap.pop();
        }
    }
    heap.into_sorted_vec()
        .into_iter()
        .map(|ranked| (ranked.key.0, ranked.stats))
        .collect()
}

impl ExecutionContext<'_> {
    /// Fold already materialized rows. The pull operator feeds the same
    /// accumulator row by row instead.
    pub(in crate::execution::interpreter) async fn fold_rows(
        &self,
        rows: Vec<ExecutionRow>,
        plan: &ir::FoldPlan,
    ) -> Result<ExecutionValue> {
        let mut fold = Fold::new(plan);
        let mut too_broad = None;
        for row in &rows {
            self.check_execution_deadline()?;
            if row.current.is_none() {
                return Err(HelixDbError::Query(
                    "aggregate fold expected element stream input, got empty row".into(),
                ));
            }
            too_broad = fold.add(self, row).await?;
            if too_broad.is_some() {
                break;
            }
        }
        Ok(ExecutionValue::Scalars(vec![fold.finish(too_broad)]))
    }
}

#[cfg(test)]
mod tests {
    use helix_ast::expr::Expr;
    use helix_ast::traversal::FoldLimits;
    use helix_planner::context::ParamBindings;

    use super::super::super::test_support;
    use super::*;

    fn fold_plan(
        group: Option<ir::FoldGroupKey>,
        measure: ir::FoldMeasure,
        functions: &[FoldFn],
        limits: FoldLimits,
    ) -> ir::FoldPlan {
        ir::FoldPlan::new(
            group,
            measure,
            ir::AtLeast::try_from_vec(functions.to_vec()).expect("functions"),
            Vec::new(),
            None,
            limits,
        )
        .expect("valid fold")
    }

    fn expr(expr: Expr) -> ir::ExprPlan {
        ir::ExprPlan::new(expr).expect("valid expression")
    }

    fn row(id: u64) -> ExecutionRow {
        ExecutionRow::current(ElementRef::Node(id))
    }

    /// Rows are synthetic nodes whose id is the only thing the fold reads, so
    /// no storage is touched.
    async fn feed(
        ctx: &ExecutionContext<'_>,
        fold: &mut Fold<'_>,
        ids: impl Iterator<Item = u64>,
    ) -> Option<TooBroad> {
        for id in ids {
            if let Some(too_broad) = fold.add(ctx, &row(id)).await.unwrap() {
                return Some(too_broad);
            }
        }
        None
    }

    fn id_measure() -> ir::FoldMeasure {
        ir::FoldMeasure::Expr(expr(Expr::Id))
    }

    #[tokio::test]
    async fn variance_matches_the_two_pass_formula() {
        let db = test_support::open_db("fold-welford").await;
        let ctx = ExecutionContext::new(&db, ParamBindings::default());
        let plan = fold_plan(
            None,
            id_measure(),
            &[FoldFn::Mean, FoldFn::VarSamp, FoldFn::Min, FoldFn::Max],
            FoldLimits::default(),
        );
        let mut fold = Fold::new(&plan);
        // A large offset would lose precision in a naive sum of squares.
        let values: Vec<u64> = (0..1000).map(|i| 1_000_000_000 + i * 7 % 101).collect();
        assert_eq!(feed(&ctx, &mut fold, values.iter().copied()).await, None);

        let n = values.len() as f64;
        let mean = values.iter().map(|&v| v as f64).sum::<f64>() / n;
        let variance = values
            .iter()
            .map(|&v| (v as f64 - mean).powi(2))
            .sum::<f64>()
            / (n - 1.0);
        let ExecutionScalar::Object(answer) = fold.finish(None) else {
            panic!("object answer")
        };
        let DbPropertyValue::Object(total) = &answer["total"] else {
            panic!("total")
        };
        let DbPropertyValue::Array(results) = &total["values"] else {
            panic!("values")
        };
        let [DbPropertyValue::F64(got_mean), DbPropertyValue::F64(got_var), DbPropertyValue::F64(min), DbPropertyValue::F64(max)] =
            results.as_slice()
        else {
            panic!("{results:?}")
        };
        assert!((got_mean - mean).abs() < 1e-6, "{got_mean} vs {mean}");
        assert!(
            (got_var - variance).abs() / variance < 1e-9,
            "{got_var} vs {variance}"
        );
        assert_eq!(
            (*min, *max),
            (
                *values.iter().min().unwrap() as f64,
                *values.iter().max().unwrap() as f64
            )
        );
    }

    #[tokio::test]
    async fn group_and_pair_limits_are_exact_and_byte_charges_are_checked_before_growth() {
        let db = test_support::open_db("fold-limits").await;
        let ctx = ExecutionContext::new(&db, ParamBindings::default());
        let by_id = || Some(ir::FoldGroupKey::ElementId);

        // Integer keys own no heap: k groups cost exactly k * GROUP_BYTES.
        for groups in [1_u64, 2, 17] {
            let limits = FoldLimits {
                max_bytes: groups * GROUP_BYTES,
                ..FoldLimits::default()
            };
            let plan = fold_plan(by_id(), id_measure(), &[FoldFn::Count], limits);
            let mut fold = Fold::new(&plan);
            assert_eq!(feed(&ctx, &mut fold, 0..groups).await, None, "{groups}");
            assert_eq!(fold.bytes, groups * GROUP_BYTES);
            assert_eq!(
                feed(&ctx, &mut fold, groups..groups + 1).await,
                Some(TooBroad::Groups(groups))
            );
            assert_eq!(fold.groups.len() as u64, groups, "no group past the limit");
        }

        // A key's heap counts: a 1000-byte string never fits in a 100-byte limit.
        let text = expr(Expr::val("x".repeat(1000)));
        let limits = FoldLimits {
            max_bytes: GROUP_BYTES + 999,
            ..FoldLimits::default()
        };
        let plan = fold_plan(
            Some(ir::FoldGroupKey::Expr(text)),
            id_measure(),
            &[FoldFn::Count],
            limits,
        );
        assert_eq!(
            feed(&ctx, &mut Fold::new(&plan), 0..1).await,
            Some(TooBroad::Groups(0))
        );

        // Ungrouped, only pairs cost bytes: k pairs cost exactly k * PAIR_BYTES.
        let distinct = ir::FoldMeasure::Distinct {
            at: ir::BindingTargetPlan::Current,
        };
        for pairs in [1_u64, 3, 40] {
            for limits in [
                FoldLimits {
                    max_bytes: pairs * PAIR_BYTES,
                    ..FoldLimits::default()
                },
                FoldLimits {
                    max_distinct: pairs,
                    ..FoldLimits::default()
                },
            ] {
                let plan = fold_plan(None, distinct.clone(), &[FoldFn::Count], limits);
                let mut fold = Fold::new(&plan);
                assert_eq!(feed(&ctx, &mut fold, 0..pairs).await, None, "{pairs}");
                assert_eq!(
                    feed(&ctx, &mut fold, pairs..pairs + 1).await,
                    Some(TooBroad::Pairs(pairs))
                );
                // A repeat of a held pair needs no room.
                assert_eq!(feed(&ctx, &mut fold, 0..1).await, None);
            }
        }
    }

    #[tokio::test]
    async fn a_row_reaching_a_group_twice_counts_once() {
        let db = test_support::open_db("fold-dedupe").await;
        let ctx = ExecutionContext::new(&db, ParamBindings::default());
        let plan = fold_plan(
            Some(ir::FoldGroupKey::Expr(expr(
                Expr::Id.modulo(Expr::val(2_i64)),
            ))),
            ir::FoldMeasure::Distinct {
                at: ir::BindingTargetPlan::Current,
            },
            &[FoldFn::Count],
            FoldLimits::default(),
        );
        let mut fold = Fold::new(&plan);
        assert_eq!(
            feed(&ctx, &mut fold, [1, 2, 3, 1, 2, 3, 3].into_iter()).await,
            None
        );
        let ExecutionScalar::Object(answer) = fold.finish(None) else {
            panic!("object answer")
        };
        let DbPropertyValue::Object(total) = &answer["total"] else {
            panic!("total")
        };
        assert_eq!(total["count"], DbPropertyValue::I64(3));
    }

    #[tokio::test]
    async fn materialized_rows_fold_like_a_stream_of_rows() {
        let db = test_support::open_db("fold-materialized").await;
        let ctx = ExecutionContext::new(&db, ParamBindings::default());
        let plan = fold_plan(
            Some(ir::FoldGroupKey::Expr(expr(
                Expr::Id.modulo(Expr::val(3_i64)),
            ))),
            id_measure(),
            &[FoldFn::Count, FoldFn::Sum, FoldFn::VarSamp],
            FoldLimits::default(),
        );
        let rows: Vec<_> = (0..100).map(row).collect();
        let mut fold = Fold::new(&plan);
        for row in &rows {
            fold.add(&ctx, row).await.unwrap();
        }
        assert_eq!(
            ctx.fold_rows(rows, &plan).await.unwrap(),
            ExecutionValue::Scalars(vec![fold.finish(None)])
        );
        // An empty row is not an element stream.
        let error = ctx
            .fold_rows(vec![ExecutionRow::empty()], &plan)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("empty row"), "{error}");
    }

    fn resident_kib() -> u64 {
        let status = std::fs::read_to_string("/proc/self/status").expect("procfs");
        let line = status
            .lines()
            .find(|line| line.starts_with("VmRSS:"))
            .expect("VmRSS");
        line.split_whitespace()
            .nth(1)
            .expect("kib")
            .parse()
            .expect("number")
    }

    /// 10M rows over 1,000 groups must leave resident memory flat: the fold
    /// keeps one accumulator per group and nothing per row. Run alone, since
    /// other tests in the process share its resident set:
    /// `cargo test -p db --lib fold_of_ten_million -- --ignored --test-threads=1 --nocapture`
    #[tokio::test]
    #[ignore = "10M-row memory soak; run alone"]
    async fn fold_of_ten_million_rows_stays_within_a_fixed_memory_bound() {
        const ROWS: u64 = 10_000_000;
        const BOUND_KIB: u64 = 8 * 1024;
        let db = test_support::open_db("fold-ten-million").await;
        let ctx = ExecutionContext::new(&db, ParamBindings::default());
        let plan = fold_plan(
            Some(ir::FoldGroupKey::Expr(expr(
                Expr::Id.modulo(Expr::val(1000_i64)),
            ))),
            id_measure(),
            &[FoldFn::Count, FoldFn::Sum, FoldFn::Mean, FoldFn::VarSamp],
            FoldLimits::default(),
        );
        let mut fold = Fold::new(&plan);
        // Warm the allocator with every group before taking the baseline.
        assert_eq!(feed(&ctx, &mut fold, 0..1000).await, None);
        let before = resident_kib();
        let started = std::time::Instant::now();
        let mut peak_growth = 0;
        for start in (1000..ROWS).step_by(100_000) {
            let end = (start + 100_000).min(ROWS);
            assert_eq!(feed(&ctx, &mut fold, start..end).await, None);
            peak_growth = peak_growth.max(resident_kib().saturating_sub(before));
        }
        println!(
            "{ROWS} rows in {:?}: resident growth peaked at {peak_growth} KiB, fold state {} B for {} groups",
            started.elapsed(),
            fold.bytes,
            fold.groups.len()
        );
        assert!(peak_growth < BOUND_KIB, "{peak_growth} KiB");
        assert_eq!(fold.total.rows, ROWS);
        assert_eq!(fold.groups.len(), 1000);
    }
}
