//! Ordered range scans over a label-scoped source, including rows missing the
//! indexed property in exact full-scan `ORDER BY` total order.
//!
//! - Effective descending: indexed rows `[p desc, $id asc]`, followed lazily
//!   by missing-property rows in ascending `$id` order only if demand outlives
//!   the indexed rows.
//! - Effective ascending: missing-property rows in ascending `$id` order,
//!   followed by indexed rows `[p asc, $id asc]`.

use std::collections::VecDeque;

use helix_ast::index::RangeIndexDirection;
use helix_planner::{catalog, exec, ir, properties};
use roaring::RoaringTreemap;

use super::super::{ExecutionContext, ExecutionRow};
use super::kv;
use crate::encoding::v2::values::property::property_value::PropertyValue as DbPropertyValue;
use crate::error::{HelixDbError, Result};
use crate::index_lifecycle::secondary::{OrderedRangeCursor, DIRECT_UNINDEXED_VERIFICATION_ROWS};
use crate::index_lifecycle::IndexElementKind;
use crate::query_resources::bitmap;

const RECORD_BATCH_ROWS: usize = helix_planner::cost::RECORD_BATCH_ROWS as usize;
const BATCH_GROWTH: usize = 8;

pub(in crate::execution::interpreter) struct OrderedRangeRows {
    element: IndexElementKind,
    keyspace: exec::ElementKeyspace,
    key: catalog::ScopedPropertyDirectionKey,
    iteration: ir::RangeScanIteration,
    phase: Phase,
}

enum Phase {
    ReadyThenDone(std::vec::IntoIter<u64>),
    ReadyThenMissing {
        ready: std::vec::IntoIter<u64>,
        emitted: RoaringTreemap,
        membership: Option<bitmap::Bitmap>,
    },
    IndexedThenMissing {
        cursor: Box<OrderedRangeCursor>,
        emitted: RoaringTreemap,
    },
    MissingThenIndexed {
        candidates: roaring::treemap::IntoIter,
        pending: VecDeque<u64>,
        batch: usize,
        membership: Option<bitmap::Bitmap>,
    },
    MissingOnly {
        candidates: roaring::treemap::IntoIter,
        pending: VecDeque<u64>,
        batch: usize,
    },
    IndexedOnly {
        cursor: Box<OrderedRangeCursor>,
    },
    Done,
}

impl ExecutionContext<'_> {
    pub(in crate::execution::interpreter) async fn open_ordered_range_rows(
        &self,
        plan: &exec::ExecAccessPlan,
        demand: Option<usize>,
    ) -> Result<OrderedRangeRows> {
        let (element, keyspace, key, iteration, membership) = match plan {
            exec::ExecAccessPlan::Node(exec::ExecNodeAccessPlan::OrderedRange {
                key,
                iteration,
                scope,
                ..
            }) => {
                let membership = match scope {
                    exec::ExecNodeOrderedRangeScope::Label(_) => None,
                    exec::ExecNodeOrderedRangeScope::Set(set) => {
                        Some(self.node_secondary_bitmap(set).await?)
                    }
                };
                (
                    IndexElementKind::Node,
                    exec::ElementKeyspace::NodeProperty,
                    key.clone(),
                    *iteration,
                    membership,
                )
            }
            exec::ExecAccessPlan::Edge(exec::ExecEdgeAccessPlan::OrderedRange {
                key,
                iteration,
                scope,
                ..
            }) => {
                let membership = match scope {
                    exec::ExecEdgeOrderedRangeScope::Label(_) => None,
                    exec::ExecEdgeOrderedRangeScope::Set(set) => {
                        Some(self.edge_secondary_bitmap(set).await?)
                    }
                };
                (
                    IndexElementKind::Edge,
                    exec::ElementKeyspace::EdgeEndpoints,
                    key.clone(),
                    *iteration,
                    membership,
                )
            }
            exec::ExecAccessPlan::Node(_)
            | exec::ExecAccessPlan::Edge(_)
            | exec::ExecAccessPlan::Limited(_) => {
                return Err(HelixDbError::InvariantViolation(
                    "ordered range cursor received another access plan".into(),
                ));
            }
        };
        if membership.as_ref().is_some_and(|ids| ids.is_empty()) || demand == Some(0) {
            return Ok(OrderedRangeRows {
                element,
                keyspace,
                key,
                iteration,
                phase: Phase::Done,
            });
        }
        let phase = match iteration.effective_direction(key.direction) {
            RangeIndexDirection::Desc => {
                open_descending(self, element, &key, iteration, membership, demand).await?
            }
            RangeIndexDirection::Asc => {
                open_ascending(self, element, &key, iteration, membership, demand).await?
            }
        };
        Ok(OrderedRangeRows {
            element,
            keyspace,
            key,
            iteration,
            phase,
        })
    }
}

impl OrderedRangeRows {
    pub(in crate::execution::interpreter) async fn next(
        &mut self,
        ctx: &ExecutionContext<'_>,
        demand: Option<usize>,
    ) -> Result<Option<ExecutionRow>> {
        loop {
            ctx.check_execution_deadline()?;
            if demand == Some(0) {
                return Ok(None);
            }
            match &mut self.phase {
                Phase::Done => return Ok(None),
                Phase::ReadyThenDone(ids) => {
                    let Some(id) = ids.next() else {
                        self.phase = Phase::Done;
                        return Ok(None);
                    };
                    return Ok(Some(ExecutionRow::current(kv::element_ref(
                        self.keyspace,
                        id,
                    ))));
                }
                Phase::ReadyThenMissing { ready, .. } => {
                    if let Some(id) = ready.next() {
                        return Ok(Some(ExecutionRow::current(kv::element_ref(
                            self.keyspace,
                            id,
                        ))));
                    }
                    let Phase::ReadyThenMissing {
                        emitted,
                        membership,
                        ..
                    } = std::mem::replace(&mut self.phase, Phase::Done)
                    else {
                        unreachable!()
                    };
                    let missing =
                        missing_tail_candidates(ctx, self.element, &self.key, membership, emitted)
                            .await?;
                    if missing.is_empty() {
                        return Ok(None);
                    }
                    self.phase = Phase::MissingOnly {
                        candidates: missing.into_iter(),
                        pending: VecDeque::new(),
                        batch: 1,
                    };
                }
                Phase::IndexedThenMissing { cursor, emitted } => {
                    let cursor_demand = demand.and_then(core::num::NonZeroUsize::new);
                    if let Some(id) = ctx.next_range_cursor(cursor, cursor_demand).await? {
                        emitted.insert(id);
                        return Ok(Some(ExecutionRow::current(kv::element_ref(
                            self.keyspace,
                            id,
                        ))));
                    }
                    let Phase::IndexedThenMissing { cursor, emitted } =
                        std::mem::replace(&mut self.phase, Phase::Done)
                    else {
                        unreachable!()
                    };
                    let membership = cursor.into_membership().into_iter().next();
                    let missing =
                        missing_tail_candidates(ctx, self.element, &self.key, membership, emitted)
                            .await?;
                    if missing.is_empty() {
                        return Ok(None);
                    }
                    self.phase = Phase::MissingOnly {
                        candidates: missing.into_iter(),
                        pending: VecDeque::new(),
                        batch: 1,
                    };
                }
                Phase::MissingOnly {
                    candidates,
                    pending,
                    batch,
                } => {
                    if let Some(id) = pending.pop_front() {
                        return Ok(Some(ExecutionRow::current(kv::element_ref(
                            self.keyspace,
                            id,
                        ))));
                    }
                    let take = demand
                        .map_or(*batch, |limit| limit.min(RECORD_BATCH_ROWS))
                        .clamp(1, RECORD_BATCH_ROWS);
                    let chunk = candidates.by_ref().take(take).collect::<RoaringTreemap>();
                    if chunk.is_empty() {
                        self.phase = Phase::Done;
                        return Ok(None);
                    }
                    *batch = (*batch).saturating_mul(BATCH_GROWTH).min(RECORD_BATCH_ROWS);
                    let verified = ctx
                        .verify_missing_property_candidates(self.element, &self.key, chunk)
                        .await?;
                    pending.extend(verified);
                }
                Phase::MissingThenIndexed {
                    candidates,
                    pending,
                    batch,
                    ..
                } => {
                    if let Some(id) = pending.pop_front() {
                        return Ok(Some(ExecutionRow::current(kv::element_ref(
                            self.keyspace,
                            id,
                        ))));
                    }
                    let take = demand
                        .map_or(*batch, |limit| limit.min(RECORD_BATCH_ROWS))
                        .clamp(1, RECORD_BATCH_ROWS);
                    let chunk = candidates.by_ref().take(take).collect::<RoaringTreemap>();
                    if chunk.is_empty() {
                        let Phase::MissingThenIndexed { membership, .. } =
                            std::mem::replace(&mut self.phase, Phase::Done)
                        else {
                            unreachable!()
                        };
                        self.phase = open_indexed_only(
                            ctx,
                            self.element,
                            &self.key,
                            self.iteration,
                            membership,
                            demand,
                        )
                        .await?;
                        continue;
                    }
                    *batch = (*batch).saturating_mul(BATCH_GROWTH).min(RECORD_BATCH_ROWS);
                    let verified = ctx
                        .verify_missing_property_candidates(self.element, &self.key, chunk)
                        .await?;
                    pending.extend(verified);
                }
                Phase::IndexedOnly { cursor } => {
                    let cursor_demand = demand.and_then(core::num::NonZeroUsize::new);
                    let Some(id) = ctx.next_range_cursor(cursor, cursor_demand).await? else {
                        self.phase = Phase::Done;
                        return Ok(None);
                    };
                    return Ok(Some(ExecutionRow::current(kv::element_ref(
                        self.keyspace,
                        id,
                    ))));
                }
            }
        }
    }
}

async fn open_descending(
    ctx: &ExecutionContext<'_>,
    element: IndexElementKind,
    key: &catalog::ScopedPropertyDirectionKey,
    iteration: ir::RangeScanIteration,
    membership: Option<bitmap::Bitmap>,
    demand: Option<usize>,
) -> Result<Phase> {
    if let Some(limit) = demand
        && iteration == ir::RangeScanIteration::Reverse
    {
        let Some(positive) = properties::PositiveUsize::new(limit) else {
            return Ok(Phase::Done);
        };
        let borrowed = membership
            .iter()
            .map(|ids| &**ids)
            .collect::<Vec<&RoaringTreemap>>();
        let ids = ctx
            .range_index_ids(
                element,
                key,
                &ir::IndexRange::All,
                iteration,
                &borrowed,
                &[],
                Some(positive),
            )
            .await?;
        if ids.len() == limit {
            return Ok(Phase::ReadyThenDone(ids.into_iter()));
        }
        let emitted = ids.iter().copied().collect::<RoaringTreemap>();
        return Ok(Phase::ReadyThenMissing {
            ready: ids.into_iter(),
            emitted,
            membership,
        });
    }
    let cursor = ctx
        .open_range_cursor(element, key, &ir::IndexRange::All, iteration, &[])
        .await?
        .with_membership(membership.into_iter().collect());
    Ok(Phase::IndexedThenMissing {
        cursor: Box::new(cursor),
        emitted: RoaringTreemap::new(),
    })
}

async fn open_ascending(
    ctx: &ExecutionContext<'_>,
    element: IndexElementKind,
    key: &catalog::ScopedPropertyDirectionKey,
    iteration: ir::RangeScanIteration,
    membership: Option<bitmap::Bitmap>,
    demand: Option<usize>,
) -> Result<Phase> {
    let missing = match &membership {
        Some(ids) => {
            if ids.len() <= DIRECT_UNINDEXED_VERIFICATION_ROWS {
                (**ids).clone()
            } else {
                let held = ctx.range_lane_owners(element, key).await?;
                let mut candidates = (**ids).clone();
                candidates -= held;
                candidates
            }
        }
        None => {
            let extra = ctx.shared_index_reads.take(1);
            let label_read = read_label_bitmap(ctx, element, key.label.as_ref());
            let lane_read = ctx.range_lane_owners(element, key);
            let (label_ids, held) = if extra.taken > 0 {
                futures::try_join!(label_read, lane_read)?
            } else {
                (label_read.await?, lane_read.await?)
            };
            drop(extra);
            let mut candidates = label_ids.into_unbudgeted();
            candidates -= held;
            candidates
        }
    };
    if missing.is_empty() {
        return open_indexed_only(ctx, element, key, iteration, membership, demand).await;
    }
    Ok(Phase::MissingThenIndexed {
        candidates: missing.into_iter(),
        pending: VecDeque::new(),
        batch: 1,
        membership,
    })
}

async fn open_indexed_only(
    ctx: &ExecutionContext<'_>,
    element: IndexElementKind,
    key: &catalog::ScopedPropertyDirectionKey,
    iteration: ir::RangeScanIteration,
    membership: Option<bitmap::Bitmap>,
    demand: Option<usize>,
) -> Result<Phase> {
    if let Some(limit) = demand
        && iteration == ir::RangeScanIteration::Reverse
    {
        let Some(positive) = properties::PositiveUsize::new(limit) else {
            return Ok(Phase::Done);
        };
        let borrowed = membership
            .iter()
            .map(|ids| &**ids)
            .collect::<Vec<&RoaringTreemap>>();
        let ids = ctx
            .range_index_ids(
                element,
                key,
                &ir::IndexRange::All,
                iteration,
                &borrowed,
                &[],
                Some(positive),
            )
            .await?;
        return Ok(Phase::ReadyThenDone(ids.into_iter()));
    }
    let cursor = ctx
        .open_range_cursor(element, key, &ir::IndexRange::All, iteration, &[])
        .await?
        .with_membership(membership.into_iter().collect());
    Ok(Phase::IndexedOnly {
        cursor: Box::new(cursor),
    })
}

async fn missing_tail_candidates(
    ctx: &ExecutionContext<'_>,
    element: IndexElementKind,
    key: &catalog::ScopedPropertyDirectionKey,
    membership: Option<bitmap::Bitmap>,
    emitted: RoaringTreemap,
) -> Result<RoaringTreemap> {
    let mut candidates = match membership {
        Some(ids) => ids.into_unbudgeted(),
        None => read_label_bitmap(ctx, element, key.label.as_ref())
            .await?
            .into_unbudgeted(),
    };
    candidates -= emitted;
    Ok(candidates)
}

async fn read_label_bitmap(
    ctx: &ExecutionContext<'_>,
    element: IndexElementKind,
    label: &str,
) -> Result<bitmap::Bitmap> {
    match element {
        IndexElementKind::Node => {
            ctx.lookup_equality_index_set("$label", &DbPropertyValue::String(label.to_owned()))
                .await
        }
        IndexElementKind::Edge => ctx.lookup_global_edge_label_index(label).await,
    }
}
