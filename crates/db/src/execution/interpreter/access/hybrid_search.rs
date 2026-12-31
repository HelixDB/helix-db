//! Hybrid search execution: reciprocal rank fusion of one vector and one BM25
//! search.
//!
//! Contract, for every form:
//!
//! - **Bounds.** Each arm `k` and the fused `limit` are evaluated once.
//!   `k` must be at most [`ir::MAX_SEARCH_RESULT_COUNT`] and `limit` at most
//!   the sum of both `k`s; a value bound through a parameter that breaks either
//!   rule fails with the same [`error::PlannerError::InvalidHybridSearch`] a
//!   literal gets (`invalid_search_result_count`, HTTP 400). A parameter that
//!   is zero, negative or not an integer also fails as its literal does:
//!   `invalid_search_result_count` for zero, and
//!   `invalid_search_result_count_expression` for the rest. Nothing is
//!   clamped.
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
//!
//! The source form ranks the whole index and drops hits whose record no
//! longer exists before ranking. The prefiltered form ranks only the input's
//! elements and keeps the first input row of each (its bindings, path and
//! sack); its candidates are current upstream rows, so it needs no existence
//! recheck. An empty input returns no rows without evaluating any parameter,
//! like the single prefiltered searches.

use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::Arc;

use helix_planner::{error, ir, properties};

use super::super::{ElementRef, ExecutionContext, ExecutionRow, ExecutionValue};
use super::search::{RestrictedTextSearchRead, RestrictedVectorSearchRead, SearchReadLimit};
use super::{rank_fusion, restricted_text};
use crate::config::{TextElementType, VectorElementType};
use crate::encoding::keys;
use crate::encoding::property::property_value::PropertyValue as DbPropertyValue;
use crate::error::{HelixDbError, Result};
use crate::search::text::{RestrictedTextCandidates, RestrictedTextCandidatesBuilder};
use crate::search::vector::{DistanceOutputVersion, RestrictedVectorCandidates, VectorEntityId};

/// One arm's final hits, best first, with the annotation each hit carries.
struct ArmHits {
    /// `$distance` for the vector arm, `$score` for the text arm.
    annotation: &'static str,
    /// Entity IDs with their annotation value.
    hits: Vec<(u64, f64)>,
}

/// What each arm ranks.
#[derive(Clone, Copy)]
enum ArmScope<'a> {
    /// The whole index.
    Index,
    /// Only these exact candidates, the same IDs for both arms.
    Candidates {
        vector: &'a RestrictedVectorCandidates,
        text: &'a Arc<RestrictedTextCandidates>,
    },
}

/// A hybrid search's runtime bounds, each evaluated once.
struct HybridSearchBounds {
    /// Each arm's evaluated `k`, in arm order.
    arm_ks: [NonZeroUsize; 2],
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
        let (mut arms, limit) = self.hybrid_arms(element, plan, ArmScope::Index).await?;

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

        let take = demand.map_or(limit, |demand| limit.min(demand.get()));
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

    /// Run a hybrid search over the exact input stream.
    ///
    /// Both arms rank only the input's elements, with their own `k`; the
    /// fused list is truncated to `limit`. Each output row is the first input
    /// row of its element, re-annotated. Input rows of the other element kind
    /// fail with [`HelixDbError::Query`].
    pub(in crate::execution::interpreter) async fn restricted_hybrid_search(
        &self,
        input: ExecutionValue,
        plan: &ir::RestrictedHybridSearchPlan,
    ) -> Result<ExecutionValue> {
        let ExecutionValue::Stream(rows) = input else {
            return Err(HelixDbError::Query(
                "hybrid_search expected an element stream input".to_string(),
            ));
        };
        if rows.is_empty() {
            return Ok(ExecutionValue::Stream(Vec::new()));
        }
        let (element, text_element) = match plan {
            ir::RestrictedHybridSearchPlan::Nodes(_) => {
                (properties::ElementKind::Node, TextElementType::Node)
            }
            ir::RestrictedHybridSearchPlan::Edges(_) => {
                (properties::ElementKind::Edge, TextElementType::Edge)
            }
        };
        let plan = plan.plan();
        let restricted_text::RestrictedTextRows {
            mut rows_by_id,
            candidates,
        } = restricted_text::unique_restricted_rows(
            rows,
            text_element,
            RestrictedTextCandidatesBuilder::new(),
            "hybrid_search",
        )?;
        let vector_candidates = RestrictedVectorCandidates::from_ids(rows_by_id.keys().copied())?;
        let text_candidates = Arc::new(candidates);
        let scope = ArmScope::Candidates {
            vector: &vector_candidates,
            text: &text_candidates,
        };

        let (arms, limit) = self.hybrid_arms(element, plan, scope).await?;

        fuse(&arms, plan.rrf_k(), limit)?
            .into_iter()
            .map(|hit| {
                let Some(mut row) = rows_by_id.remove(&hit.id) else {
                    return Err(HelixDbError::InvariantViolation(format!(
                        "restricted hybrid search returned entity {} outside its candidates",
                        hit.id
                    )));
                };
                annotate(&mut row, &hit, &arms);
                Ok(row)
            })
            .collect::<Result<Vec<_>>>()
            .map(ExecutionValue::Stream)
    }

    /// Evaluate the bounds, then run both arms over `scope` concurrently and
    /// return their hits with the fused `limit`. Both arms always finish, and
    /// the vector arm's error wins when both fail, so the surfaced error never
    /// depends on timing.
    async fn hybrid_arms(
        &self,
        element: properties::ElementKind,
        plan: &ir::HybridSearchPlan,
        scope: ArmScope<'_>,
    ) -> Result<([ArmHits; 2], usize)> {
        let HybridSearchBounds {
            arm_ks: [vector_k, text_k],
            limit,
        } = self.hybrid_search_bounds(plan).await?;
        let [vector, text] = plan.arms();
        let (vector, text) = futures::join!(
            Box::pin(self.hybrid_arm_hits(element, plan.label(), vector, vector_k, scope)),
            Box::pin(self.hybrid_arm_hits(element, plan.label(), text, text_k, scope)),
        );
        Ok(([vector?, text?], limit))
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
        let limit = self
            .search_limit(plan.limit(), error::PlannerError::hybrid_search_limit)
            .await?
            .get();
        if limit > arms {
            return Err(HelixDbError::Planner(
                error::PlannerError::InvalidHybridSearch(
                    ir::HybridSearchPlanError::LimitExceedsArms { limit, arms },
                ),
            ));
        }
        Ok(HybridSearchBounds { arm_ks, limit })
    }

    async fn hybrid_arm_k(&self, arm: ir::RankArmRef<'_>) -> Result<NonZeroUsize> {
        let k = self
            .search_limit(arm.k(), |error| {
                error::PlannerError::search_result_count(arm.kind(), error)
            })
            .await?;
        if k.get() > ir::MAX_SEARCH_RESULT_COUNT {
            return Err(HelixDbError::Planner(
                error::PlannerError::InvalidHybridSearch(
                    ir::HybridSearchPlanError::ArmCountExceeded {
                        kind: arm.kind(),
                        actual: k.get(),
                    },
                ),
            ));
        }
        Ok(k)
    }

    /// Run one arm over `scope` with its evaluated `k` and no downstream
    /// demand.
    async fn hybrid_arm_hits(
        &self,
        element: properties::ElementKind,
        label: &ir::NonEmptyString,
        arm: ir::RankArmRef<'_>,
        k: NonZeroUsize,
        scope: ArmScope<'_>,
    ) -> Result<ArmHits> {
        let k = ir::SearchLimitPlan::Literal(k);
        let limit = SearchReadLimit::new(&k, None);
        match arm {
            ir::RankArmRef::Vector(arm) => {
                let element_type = match element {
                    properties::ElementKind::Node => VectorElementType::Node,
                    properties::ElementKind::Edge => VectorElementType::Edge,
                };
                let results = match scope {
                    ArmScope::Index => {
                        self.vector_search_results(
                            element_type,
                            label,
                            &arm.property,
                            &arm.index,
                            &arm.query_vector,
                            limit,
                        )
                        .await?
                    }
                    ArmScope::Candidates { vector, .. } => {
                        self.restricted_vector_search_results(
                            element_type,
                            label,
                            &arm.property,
                            &arm.index,
                            &arm.query_vector,
                            RestrictedVectorSearchRead::new(limit, vector),
                        )
                        .await?
                    }
                };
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
                let hits = match scope {
                    ArmScope::Index => {
                        self.text_search_hits(
                            element_type,
                            label,
                            &arm.property,
                            &arm.index,
                            &arm.query_text,
                            limit,
                        )
                        .await?
                    }
                    ArmScope::Candidates { text, .. } => {
                        self.restricted_text_search_hits(
                            element_type,
                            label,
                            &arm.property,
                            &arm.index,
                            &arm.query_text,
                            RestrictedTextSearchRead::new(limit, Arc::clone(text)),
                        )
                        .await?
                    }
                }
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

#[cfg(test)]
mod tests {
    use helix_ast::expr::StreamBound;
    use helix_ast::hybrid::{HybridTextArm, HybridVectorArm, RrfK};
    use helix_planner::{catalog, context, planning};

    use super::super::super::test_support;
    use super::*;

    /// The planner only feeds element streams to the step; any other value is
    /// a query error, not a panic.
    #[tokio::test]
    async fn within_rejects_a_value_that_is_not_an_element_stream() {
        let db = test_support::open_db("hybrid-within-non-stream").await;
        let key = |property| {
            catalog::SearchIndexKey::try_new(catalog::ElementKind::Node, "Doc", property).unwrap()
        };
        let indexes = catalog::IndexCatalogSnapshot::default()
            .with_vector(key("embedding"), catalog::SearchIndexScope::Unscoped)
            .with_text(key("body"), catalog::SearchIndexScope::Unscoped);
        let plan = planning::search::node_hybrid_search(
            &indexes,
            planning::search::HybridSearchAst {
                label: "Doc",
                tenant_value: None,
                vector: &HybridVectorArm::new("embedding", vec![1.0, 0.0], 5),
                text: &HybridTextArm::new("body", "graph", 5),
                rrf_k: RrfK::DEFAULT,
                limit: &StreamBound::Literal(3),
            },
        )
        .unwrap();
        let ctx = ExecutionContext::new(&db, context::ParamBindings::default());

        let error = ctx
            .restricted_hybrid_search(
                ExecutionValue::Count(1),
                &ir::RestrictedHybridSearchPlan::Nodes(plan),
            )
            .await
            .unwrap_err();

        assert!(
            matches!(&error, HelixDbError::Query(message)
                if message == "hybrid_search expected an element stream input"),
            "{error:?}"
        );
        db.close().await.unwrap();
    }

    /// An arm that lists an entity twice breaks the arms' uniqueness
    /// invariant and fails the step instead of double-counting it.
    #[test]
    fn a_duplicate_arm_hit_is_an_invariant_violation() {
        let arms = [
            ArmHits {
                annotation: "$distance",
                hits: vec![(1, 0.1), (2, 0.2)],
            },
            ArmHits {
                annotation: "$score",
                hits: vec![(3, 2.0), (3, 1.0)],
            },
        ];

        let error = fuse(&arms, RrfK::DEFAULT, 10).unwrap_err();

        assert!(
            matches!(&error, HelixDbError::InvariantViolation(message)
                if message == "hybrid search arm 1 returned entity 3 twice"),
            "{error:?}"
        );
    }
}
