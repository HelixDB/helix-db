//! Hybrid search execution: reciprocal rank fusion of one vector and one BM25
//! search.
//!
//! Contract, for every form:
//!
//! - **Bounds.** Each arm `k` and the fused `limit` are evaluated once.
//!   `k` must be at most [`ir::MAX_SEARCH_RESULT_COUNT`] and `limit` at most
//!   the sum of both `k`s; a value bound through a parameter that breaks either
//!   rule fails with [`HelixDbError::Query`]. Nothing is clamped.
//! - **Demand isolation.** Each arm ranks exactly its own `k` results; the
//!   downstream demand and `limit` only truncate the fused list, so a later
//!   `limit(1)` returns the best fused row, not the best row of one arm.
//! - **Concurrency.** Both arms run concurrently and the step waits for both.
//!   When both fail, the vector arm's error is returned, so the surfaced error
//!   never depends on timing.
//! - **Consistency.** Both arms read the same request snapshot. Under Strong
//!   consistency each arm overlays every queued write and fails with retryable
//!   backpressure past its suppression limit. Under Eventual consistency each
//!   arm keeps its own eventual behaviour: text drops non-current hits, and
//!   vector may rank an entity by its published vector. Each arm overlays the
//!   oldest pending entities of its own queue family, so one entity can be
//!   ranked from its new text in one arm and its last published vector in the
//!   other.
//! - **Annotations.** Every row carries `$rrf_score`, plus `$distance` when the
//!   vector arm found it and `$score` when the text arm found it. Stale
//!   upstream values of the three are removed first.

use std::collections::BTreeSet;
use std::num::NonZeroUsize;

use helix_planner::{ir, properties};

use super::super::{ElementRef, ExecutionContext, ExecutionRow, ExecutionValue};
use super::rank_fusion;
use super::search::SearchReadLimit;
use crate::config::{TextElementType, VectorElementType};
use crate::encoding::keys;
use crate::encoding::property::property_value::PropertyValue as DbPropertyValue;
use crate::error::{HelixDbError, Result};
use crate::search::vector::{DistanceOutputVersion, VectorEntityId};

/// One arm's final hits, best first, with the annotation each hit carries.
struct ArmHits {
    /// `$distance` for the vector arm, `$score` for the text arm.
    annotation: &'static str,
    /// Entity IDs with their annotation value.
    hits: Vec<(u64, f64)>,
}

/// A hybrid search's runtime bounds, each evaluated once.
struct HybridSearchBounds {
    /// Each arm's evaluated `k`, in arm order.
    arm_ks: [ir::SearchLimitPlan; 2],
    /// Most fused rows.
    limit: usize,
}

impl ExecutionContext<'_> {
    /// Run a hybrid search source over `element` rows.
    ///
    /// Both arms read their own `k`; `demand` (the pull consumer's remaining
    /// row count) only truncates the fused list. Hits whose record no longer
    /// exists are dropped from both arms before ranking, so each arm's ranks
    /// match what the single search would return.
    pub(in crate::execution::interpreter) async fn hybrid_search(
        &self,
        element: properties::ElementKind,
        plan: &ir::HybridSearchPlan,
        demand: Option<properties::PositiveUsize>,
    ) -> Result<ExecutionValue> {
        let bounds = self.hybrid_search_bounds(plan).await?;
        let [vector, text] = plan.arms();
        let [vector_k, text_k] = &bounds.arm_ks;
        let (vector, text) = futures::join!(
            Box::pin(self.hybrid_arm_hits(element, plan.label(), vector, vector_k)),
            Box::pin(self.hybrid_arm_hits(element, plan.label(), text, text_k)),
        );
        let mut arms = [vector?, text?];

        let union = arms
            .iter()
            .flat_map(|arm| arm.hits.iter().map(|(id, _)| *id))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let existing = match element {
            properties::ElementKind::Node => {
                self.retain_existing(union, |id| {
                    keys::DataKeyKind::NodeProperty(keys::NodePropertyKey::new(*id))
                })
                .await?
            }
            properties::ElementKind::Edge => {
                self.retain_existing(union, |id| {
                    keys::DataKeyKind::EdgeEndpoints(keys::EdgeEndpointsKey::new(*id))
                })
                .await?
            }
        }
        .into_iter()
        .collect::<BTreeSet<_>>();
        arms.iter_mut()
            .for_each(|arm| arm.hits.retain(|(id, _)| existing.contains(id)));

        let take = demand.map_or(bounds.limit, |demand| bounds.limit.min(demand.get()));
        let current = |id| match element {
            properties::ElementKind::Node => ElementRef::Node(id),
            properties::ElementKind::Edge => ElementRef::Edge(id),
        };
        Ok(ExecutionValue::Stream(
            fuse(&arms, plan.rrf_k(), take)?
                .into_iter()
                .map(|hit| {
                    let mut row = ExecutionRow::current(current(hit.id));
                    annotate(&mut row, &hit, &arms);
                    row
                })
                .collect(),
        ))
    }

    /// Evaluate each arm `k` and the fused `limit` once, in arm order then the
    /// limit, so the first invalid value is reported.
    async fn hybrid_search_bounds(
        &self,
        plan: &ir::HybridSearchPlan,
    ) -> Result<HybridSearchBounds> {
        let [vector, text] = plan.arms();
        let arm_ks = [
            self.hybrid_arm_k(vector).await?,
            self.hybrid_arm_k(text).await?,
        ];
        let arms = arm_ks.iter().map(|k| k.get()).sum::<usize>();
        let limit = self.search_limit(plan.limit()).await?;
        if limit > arms {
            return Err(HelixDbError::Query(
                ir::HybridSearchPlanError::LimitExceedsArms { limit, arms }.to_string(),
            ));
        }
        Ok(HybridSearchBounds {
            arm_ks: arm_ks.map(ir::SearchLimitPlan::Literal),
            limit,
        })
    }

    async fn hybrid_arm_k(&self, arm: ir::RankArmRef<'_>) -> Result<NonZeroUsize> {
        let k = self.search_limit(arm.k()).await?;
        if k > ir::MAX_SEARCH_RESULT_COUNT {
            return Err(HelixDbError::Query(
                ir::HybridSearchPlanError::ArmCountExceeded {
                    kind: arm.kind(),
                    actual: k,
                }
                .to_string(),
            ));
        }
        Ok(NonZeroUsize::new(k).expect("search limits are positive"))
    }

    /// Run one arm over the whole index with no downstream demand.
    async fn hybrid_arm_hits(
        &self,
        element: properties::ElementKind,
        label: &ir::NonEmptyString,
        arm: ir::RankArmRef<'_>,
        k: &ir::SearchLimitPlan,
    ) -> Result<ArmHits> {
        match arm {
            ir::RankArmRef::Vector(arm) => {
                let element_type = match element {
                    properties::ElementKind::Node => VectorElementType::Node,
                    properties::ElementKind::Edge => VectorElementType::Edge,
                };
                let results = self
                    .vector_search_results(
                        element_type,
                        label,
                        &arm.property,
                        &arm.index,
                        &arm.query_vector,
                        SearchReadLimit::new(k, None),
                    )
                    .await?;
                let hits = results
                    .into_iter()
                    .map(|result| {
                        let id = match (element, result.entity_id()) {
                            (properties::ElementKind::Node, VectorEntityId::Node(id))
                            | (properties::ElementKind::Edge, VectorEntityId::Edge(id)) => id,
                            (properties::ElementKind::Node, VectorEntityId::Edge(_))
                            | (properties::ElementKind::Edge, VectorEntityId::Node(_)) => {
                                return Err(HelixDbError::InvariantViolation(format!(
                                    "hybrid search over {element:?} rows got a vector result of the other kind"
                                )));
                            }
                        };
                        let distance =
                            result.materialize_distance(DistanceOutputVersion::CurrentScore);
                        Ok((id, distance.value() as f64))
                    })
                    .collect::<Result<_>>()?;
                Ok(ArmHits {
                    annotation: "$distance",
                    hits,
                })
            }
            ir::RankArmRef::Text(arm) => {
                let element_type = match element {
                    properties::ElementKind::Node => TextElementType::Node,
                    properties::ElementKind::Edge => TextElementType::Edge,
                };
                let hits = self
                    .text_search_hits(
                        element_type,
                        label,
                        &arm.property,
                        &arm.index,
                        &arm.query_text,
                        SearchReadLimit::new(k, None),
                    )
                    .await?
                    .into_iter()
                    .map(|hit| (hit.entity_id, f64::from(hit.score)))
                    .collect();
                Ok(ArmHits {
                    annotation: "$score",
                    hits,
                })
            }
        }
    }
}

/// Fuse the arms' final lists. A duplicate ID within one arm breaks the
/// arms' uniqueness invariant.
fn fuse(
    arms: &[ArmHits; 2],
    rrf_k: helix_ast::hybrid::RrfK,
    take: usize,
) -> Result<Vec<rank_fusion::FusedHit<2>>> {
    let ids = arms
        .each_ref()
        .map(|arm| arm.hits.iter().map(|(id, _)| *id).collect::<Vec<_>>());
    rank_fusion::reciprocal_rank_fusion(ids.each_ref().map(Vec::as_slice), rrf_k, take).map_err(
        |rank_fusion::DuplicateArmId { arm, id }| {
            HelixDbError::InvariantViolation(format!(
                "hybrid search arm {arm} returned entity {id} twice"
            ))
        },
    )
}

/// Replace a row's search annotations with the fused hit's: `$rrf_score`
/// always, and each arm's annotation when that arm found the row.
fn annotate(row: &mut ExecutionRow, hit: &rank_fusion::FusedHit<2>, arms: &[ArmHits; 2]) {
    let name = ir::NonEmptyString::from_static;
    let properties = &mut row.virtual_properties;
    [ir::RRF_SCORE_PROPERTY, "$distance", "$score"]
        .into_iter()
        .for_each(|annotation| properties.remove(&name(annotation)));
    properties.insert(
        name(ir::RRF_SCORE_PROPERTY),
        DbPropertyValue::F64(hit.rrf_score),
    );
    hit.ranks
        .iter()
        .zip(arms)
        .filter_map(|(rank, arm)| rank.map(|rank| (arm, rank)))
        .for_each(|(arm, rank)| {
            properties.insert(
                name(arm.annotation),
                DbPropertyValue::F64(arm.hits[rank.get() - 1].1),
            );
        });
}
