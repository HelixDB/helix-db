//! Shortest-path execution.
//!
//! The planner validates the static payload. Runtime execution resolves each
//! endpoint to exactly one existing node, then runs an unweighted breadth-first
//! search over adjacency data or label-neighbor indexes.
//!
//! A target with no edge that can enter it (no incoming edge for `Out`, no
//! outgoing edge for `In`, no edge at all for `Both`, always restricted to the
//! label filter) cannot be reached, so the search returns an empty path after
//! one read instead of walking the source's whole component. A source with no
//! usable edge needs no such check: its first expansion is already one read.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use helix_ast::graph::NodeRef;
use helix_ast::traversal::ShortestPathDirection;

use super::*;
use crate::encoding::keys;
use crate::encoding::v2::values;

impl<'db> ExecutionContext<'db> {
    pub(in crate::execution::interpreter) async fn execute_shortest_path(
        &mut self,
        plan: &ir::ShortestPathPlan,
    ) -> Result<ExecutionValue> {
        let Some(source) = self
            .resolve_shortest_path_endpoint(&plan.source, "shortest_path.source")
            .await?
        else {
            return Ok(ExecutionValue::Scalars(Vec::new()));
        };
        let Some(target) = self
            .resolve_shortest_path_endpoint(&plan.target, "shortest_path.target")
            .await?
        else {
            return Ok(ExecutionValue::Scalars(Vec::new()));
        };
        if source == target {
            return Ok(ExecutionValue::Scalars(vec![ExecutionScalar::NodeId(
                source,
            )]));
        }
        let reverse = match plan.direction {
            ShortestPathDirection::Out => ShortestPathDirection::In,
            ShortestPathDirection::In => ShortestPathDirection::Out,
            ShortestPathDirection::Both => ShortestPathDirection::Both,
        };
        self.check_execution_deadline()?;
        if self
            .shortest_path_edge_count(target, plan.label.as_ref(), reverse)
            .await?
            == 0
        {
            return Ok(ExecutionValue::Scalars(Vec::new()));
        }

        let mut queue = VecDeque::from([source]);
        let mut visited = BTreeSet::from([source]);
        let mut predecessor = BTreeMap::<u64, u64>::new();
        let mut found = false;

        for _depth in 0..plan.max_depth.get() {
            self.check_execution_deadline()?;
            let level_len = queue.len();
            if level_len == 0 {
                break;
            }
            for _ in 0..level_len {
                self.check_execution_deadline()?;
                let Some(current) = queue.pop_front() else {
                    break;
                };
                for neighbor in self
                    .shortest_path_neighbors(current, plan.label.as_ref(), plan.direction)
                    .await?
                {
                    self.check_execution_deadline()?;
                    if !visited.insert(neighbor) {
                        continue;
                    }
                    predecessor.insert(neighbor, current);
                    if neighbor == target {
                        found = true;
                        break;
                    }
                    queue.push_back(neighbor);
                }
                if found {
                    break;
                }
            }
            if found {
                break;
            }
        }

        if !found {
            return Ok(ExecutionValue::Scalars(Vec::new()));
        }

        let mut path = vec![target];
        let mut current = target;
        while current != source {
            self.check_execution_deadline()?;
            let Some(previous) = predecessor.get(&current).copied() else {
                return Err(HelixDbError::InvariantViolation(
                    "shortest path predecessor chain is incomplete".to_string(),
                ));
            };
            current = previous;
            path.push(current);
        }
        path.reverse();
        Ok(ExecutionValue::Scalars(
            path.into_iter().map(ExecutionScalar::NodeId).collect(),
        ))
    }

    async fn resolve_shortest_path_endpoint(
        &self,
        reference: &NodeRef,
        op: &'static str,
    ) -> Result<Option<u64>> {
        let ids = match reference {
            NodeRef::All => {
                return Err(HelixDbError::Query(format!(
                    "{op} must resolve to exactly one node, got all nodes"
                )));
            }
            NodeRef::Ids(ids) => ids.clone(),
            NodeRef::Var(variable) => {
                let variable = ir::NonEmptyString::new(variable.clone()).ok_or_else(|| {
                    HelixDbError::Query(format!("{op} variable name must not be empty"))
                })?;
                self.variable_nodes(&variable)?
            }
            NodeRef::Param(param) => {
                let param = ir::NonEmptyString::new(param.clone()).ok_or_else(|| {
                    HelixDbError::Query(format!("{op} parameter name must not be empty"))
                })?;
                self.param_ids(&param)?
            }
        };

        match ids.as_slice() {
            [] => Ok(None),
            [id] => Ok(self.node_exists(*id).await?.then_some(*id)),
            _ => Err(HelixDbError::Query(format!(
                "{op} must resolve to exactly one node, got {} nodes",
                ids.len()
            ))),
        }
    }

    async fn node_exists(&self, node_id: u64) -> Result<bool> {
        let key = keys::DataKey::Data {
            scope: self.tenant_scope,
            kind: keys::DataKeyKind::NodeProperty(keys::NodePropertyKey::new(node_id)),
        }
        .to_bytes();
        self.get_raw(&key).await.map(|value| value.is_some())
    }

    /// Sorted, deduplicated neighbors of `node_id` one hop along `direction`,
    /// restricted to `label` when present. Self-loops and parallel edges
    /// collapse to one entry, so callers see each neighbor once.
    async fn shortest_path_neighbors(
        &self,
        node_id: u64,
        label: Option<&ir::NonEmptyString>,
        direction: ShortestPathDirection,
    ) -> Result<Vec<u64>> {
        #[cfg(test)]
        self.pull_work
            .expansion_parents
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        match label {
            Some(label) => {
                self.shortest_path_labeled_neighbors(node_id, direction, label)
                    .await
            }
            None => self.shortest_path_any_neighbors(node_id, direction).await,
        }
    }

    /// Number of edges leaving `node_id` along `direction`, restricted to
    /// `label` when present, counted on the stored bitmaps without listing
    /// them, so a hub costs one row decode rather than a sorted copy of every
    /// neighbor. `Both` adds the two directions, so a neighbor linked both
    /// ways counts twice: zero still means no neighbor at all.
    async fn shortest_path_edge_count(
        &self,
        node_id: u64,
        label: Option<&ir::NonEmptyString>,
        direction: ShortestPathDirection,
    ) -> Result<u64> {
        #[cfg(test)]
        self.pull_work
            .expansion_parents
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let outgoing = matches!(
            direction,
            ShortestPathDirection::Out | ShortestPathDirection::Both
        );
        let incoming = matches!(
            direction,
            ShortestPathDirection::In | ShortestPathDirection::Both
        );
        let Some(label) = label else {
            let key = keys::DataKey::Data {
                scope: self.tenant_scope,
                kind: keys::DataKeyKind::Adjacency(keys::AdjacencyKey::new(node_id)),
            }
            .to_bytes();
            let Some(value) = self.get_raw(&key).await? else {
                return Ok(0);
            };
            let edges = match direction {
                ShortestPathDirection::Out => values::adjacency::decode_out_edges(&value)?,
                ShortestPathDirection::In => values::adjacency::decode_in_edges(&value)?,
                ShortestPathDirection::Both => values::adjacency::decode_edges(&value)?,
            };
            return Ok((edges.num_edges_out() + edges.num_edges_in()) as u64);
        };
        let mut count = 0;
        if outgoing {
            count += self
                .lookup_neighbors_by_label(
                    crate::encoding::indexes::EdgeDirection::Out,
                    node_id,
                    label.as_ref(),
                )
                .await?
                .len();
        }
        if incoming {
            count += self
                .lookup_neighbors_by_label(
                    crate::encoding::indexes::EdgeDirection::In,
                    node_id,
                    label.as_ref(),
                )
                .await?
                .len();
        }
        Ok(count)
    }

    async fn shortest_path_any_neighbors(
        &self,
        node_id: u64,
        direction: ShortestPathDirection,
    ) -> Result<Vec<u64>> {
        let key = keys::DataKey::Data {
            scope: self.tenant_scope,
            kind: keys::DataKeyKind::Adjacency(keys::AdjacencyKey::new(node_id)),
        }
        .to_bytes();
        let Some(value) = self.get_raw(&key).await? else {
            return Ok(Vec::new());
        };
        let edges = values::adjacency::decode_edges(&value)?;
        let mut out = BTreeSet::new();
        match direction {
            ShortestPathDirection::Out | ShortestPathDirection::Both => {
                out.extend(edges.iter_out())
            }
            ShortestPathDirection::In => {}
        }
        match direction {
            ShortestPathDirection::In | ShortestPathDirection::Both => out.extend(edges.iter_in()),
            ShortestPathDirection::Out => {}
        }
        Ok(out.into_iter().collect())
    }

    async fn shortest_path_labeled_neighbors(
        &self,
        node_id: u64,
        direction: ShortestPathDirection,
        label: &ir::NonEmptyString,
    ) -> Result<Vec<u64>> {
        let mut out = BTreeSet::new();
        match direction {
            ShortestPathDirection::Out | ShortestPathDirection::Both => {
                out.extend(
                    self.lookup_neighbors_by_label(
                        crate::encoding::indexes::EdgeDirection::Out,
                        node_id,
                        label.as_ref(),
                    )
                    .await?,
                );
            }
            ShortestPathDirection::In => {}
        }
        match direction {
            ShortestPathDirection::In | ShortestPathDirection::Both => {
                out.extend(
                    self.lookup_neighbors_by_label(
                        crate::encoding::indexes::EdgeDirection::In,
                        node_id,
                        label.as_ref(),
                    )
                    .await?,
                );
            }
            ShortestPathDirection::Out => {}
        }
        Ok(out.into_iter().collect())
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use helix_planner::context::ParamBindings;

    use super::super::test_support;
    use super::*;
    use crate::encoding::{indexes, keys};

    fn search_plan(
        source: u64,
        target: u64,
        label: Option<&str>,
        direction: ShortestPathDirection,
        max_depth: usize,
    ) -> ir::ShortestPathPlan {
        ir::ShortestPathPlan {
            source: NodeRef::id(source),
            target: NodeRef::id(target),
            label: label.map(|label| ir::NonEmptyString::new(label).unwrap()),
            direction,
            max_depth: NonZeroUsize::new(max_depth).unwrap(),
        }
    }

    async fn add_nodes(db: &crate::HelixDB, count: usize) -> Vec<u64> {
        let mut ids = Vec::with_capacity(count);
        for _ in 0..count {
            ids.push(test_support::add_node_with_properties(db, "Node", Vec::new()).await);
        }
        ids
    }

    /// Runs `plan` on a fresh context and returns the path plus how many
    /// neighbor rows the search read, as neighbor lists or edge counts.
    async fn run_counted(db: &crate::HelixDB, plan: &ir::ShortestPathPlan) -> (Vec<u64>, usize) {
        let mut context = ExecutionContext::new(db, ParamBindings::default());
        let ExecutionValue::Scalars(path) = context.execute_shortest_path(plan).await.unwrap()
        else {
            panic!("shortest path returns scalars");
        };
        let path = path
            .into_iter()
            .map(|scalar| {
                let ExecutionScalar::NodeId(id) = scalar else {
                    panic!("shortest path returns node ids, got {scalar:?}");
                };
                id
            })
            .collect();
        (path, context.pull_work.snapshot().expansion_parents)
    }

    #[tokio::test]
    async fn shortest_path_to_a_target_without_entering_edges_reads_one_row() {
        for component_size in [4, 32] {
            let db = test_support::open_db("shortest-path-isolated-target").await;
            let nodes = add_nodes(&db, component_size).await;
            let isolated = test_support::add_node_with_properties(&db, "Node", Vec::new()).await;
            // A strongly connected ring: the old search walked all of it.
            for (index, from) in nodes.iter().enumerate() {
                let to = nodes[(index + 1) % nodes.len()];
                test_support::add_edge(&db, *from, to, "LINK").await;
            }
            // The target only has an outgoing edge, so nothing can enter it.
            test_support::add_edge(&db, isolated, nodes[0], "LINK").await;

            for label in [None, Some("LINK")] {
                let plan = search_plan(
                    nodes[0],
                    isolated,
                    label,
                    ShortestPathDirection::Out,
                    component_size * 2,
                );
                assert_eq!(run_counted(&db, &plan).await, (Vec::new(), 1));
            }
            // Reversed, the same edge is the only way in.
            let plan = search_plan(
                nodes[0],
                isolated,
                None,
                ShortestPathDirection::In,
                component_size * 2,
            );
            assert_eq!(run_counted(&db, &plan).await.0, vec![nodes[0], isolated]);
            db.close().await.expect("test database closes");
        }
    }

    #[tokio::test]
    async fn shortest_path_early_exit_respects_direction_and_label() {
        let db = test_support::open_db("shortest-path-early-exit-direction").await;
        let [a, b, c] = add_nodes(&db, 3).await[..] else {
            panic!("three nodes");
        };
        test_support::add_edge(&db, a, b, "LINK").await;
        test_support::add_edge(&db, b, c, "OTHER").await;

        // `a` has no incoming edge: unreachable along `Out`, one read.
        let out = search_plan(c, a, None, ShortestPathDirection::Out, 4);
        assert_eq!(run_counted(&db, &out).await, (Vec::new(), 1));
        // Along `In` and `Both`, `a` is entered through its outgoing edge.
        let inward = search_plan(c, a, None, ShortestPathDirection::In, 4);
        assert_eq!(run_counted(&db, &inward).await.0, vec![c, b, a]);
        let both = search_plan(c, a, None, ShortestPathDirection::Both, 4);
        assert_eq!(run_counted(&db, &both).await.0, vec![c, b, a]);

        // `c` is entered only by an `OTHER` edge: a `LINK` search stops at once.
        let wrong_label = search_plan(a, c, Some("LINK"), ShortestPathDirection::Out, 4);
        assert_eq!(run_counted(&db, &wrong_label).await, (Vec::new(), 1));
        let wrong_label = search_plan(a, c, Some("LINK"), ShortestPathDirection::Both, 4);
        assert_eq!(run_counted(&db, &wrong_label).await, (Vec::new(), 1));
        let right_label = search_plan(b, c, Some("OTHER"), ShortestPathDirection::Out, 4);
        assert_eq!(run_counted(&db, &right_label).await.0, vec![b, c]);
        // Along `In`, `a` is entered through its outgoing `LINK` edge.
        let inward_label = search_plan(b, a, Some("LINK"), ShortestPathDirection::In, 4);
        assert_eq!(run_counted(&db, &inward_label).await.0, vec![b, a]);
        db.close().await.expect("test database closes");
    }

    #[tokio::test]
    async fn shortest_path_endpoint_edge_cases_stay_correct() {
        let db = test_support::open_db("shortest-path-endpoint-edge-cases").await;
        let [lonely, looped, a, b] = add_nodes(&db, 4).await[..] else {
            panic!("four nodes");
        };
        test_support::add_edge(&db, looped, looped, "LINK").await;
        test_support::add_edge(&db, a, b, "LINK").await;

        // A source without edges ends after the target check and one expansion.
        let plan = search_plan(lonely, b, None, ShortestPathDirection::Out, 4);
        assert_eq!(run_counted(&db, &plan).await, (Vec::new(), 2));
        // A target that never had an edge has no adjacency row at all.
        let plan_to_lonely = search_plan(a, lonely, None, ShortestPathDirection::Out, 4);
        assert_eq!(run_counted(&db, &plan_to_lonely).await, (Vec::new(), 1));
        // A self-loop is an entering edge, but it never leads anywhere else.
        let plan = search_plan(a, looped, None, ShortestPathDirection::Both, 4);
        assert_eq!(run_counted(&db, &plan).await.0, Vec::<u64>::new());
        // Same endpoint returns before any read, even without edges.
        let plan = search_plan(lonely, lonely, None, ShortestPathDirection::Out, 1);
        assert_eq!(run_counted(&db, &plan).await, (vec![lonely], 0));
        db.close().await.expect("test database closes");
    }

    #[tokio::test]
    async fn shortest_path_returns_empty_for_absent_source_and_target_nodes() {
        let db = test_support::open_db("shortest-path-missing-endpoints").await;
        let mut context = ExecutionContext::new(&db, ParamBindings::default());

        assert_eq!(
            context
                .execute_shortest_path(&search_plan(99, 100, None, ShortestPathDirection::Out, 2))
                .await
                .unwrap(),
            ExecutionValue::Scalars(Vec::new())
        );

        let source = test_support::add_node_with_properties(&db, "Node", Vec::new()).await;
        let mut context = ExecutionContext::new(&db, ParamBindings::default());
        assert_eq!(
            context
                .execute_shortest_path(&search_plan(
                    source,
                    100,
                    None,
                    ShortestPathDirection::Out,
                    2
                ))
                .await
                .unwrap(),
            ExecutionValue::Scalars(Vec::new())
        );
    }

    #[tokio::test]
    async fn shortest_path_endpoint_resolution_rejects_invalid_runtime_shapes() {
        let db = test_support::open_db("shortest-path-endpoint-contracts").await;
        let context = ExecutionContext::new(&db, ParamBindings::default());

        assert!(matches!(
            context
                .resolve_shortest_path_endpoint(&NodeRef::All, "source")
                .await,
            Err(HelixDbError::Query(message)) if message.contains("all nodes")
        ));
        assert!(matches!(
            context
                .resolve_shortest_path_endpoint(&NodeRef::var(""), "source")
                .await,
            Err(HelixDbError::Query(message)) if message.contains("variable name")
        ));
        assert!(matches!(
            context
                .resolve_shortest_path_endpoint(&NodeRef::param(""), "target")
                .await,
            Err(HelixDbError::Query(message)) if message.contains("parameter name")
        ));
        assert!(matches!(
            context
                .resolve_shortest_path_endpoint(&NodeRef::ids([1, 2]), "target")
                .await,
            Err(HelixDbError::Query(message)) if message.contains("got 2 nodes")
        ));
        assert_eq!(
            context
                .resolve_shortest_path_endpoint(&NodeRef::ids([]), "target")
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn shortest_path_neighbor_reads_handle_missing_and_incoming_labeled_rows() {
        let db = test_support::open_db("shortest-path-empty-neighbors").await;
        let context = ExecutionContext::new(&db, ParamBindings::default());

        assert!(context
            .shortest_path_any_neighbors(99, ShortestPathDirection::Out)
            .await
            .unwrap()
            .is_empty());
        assert!(context
            .shortest_path_labeled_neighbors(
                99,
                ShortestPathDirection::In,
                &ir::NonEmptyString::new("LINK").unwrap(),
            )
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn shortest_path_propagates_corrupt_labeled_neighbor_rows() {
        let db = test_support::open_db("shortest-path-corrupt-labeled-neighbors").await;
        let inner = db.inner_db();
        let label = ir::NonEmptyString::new("LINK").unwrap();

        for (index_direction, path_direction) in [
            (indexes::EdgeDirection::Out, ShortestPathDirection::Out),
            (indexes::EdgeDirection::In, ShortestPathDirection::In),
        ] {
            inner
                .put(
                    keys::DataKey::Data {
                        scope: keys::scope::DataScope::LegacyUnscoped,
                        kind: keys::DataKeyKind::PropertyIndex(
                            indexes::PropertyIndexKey::EdgeLabelNeighbor(
                                indexes::label::EdgeLabelNeighborKey::new(
                                    index_direction,
                                    7,
                                    indexes::label::LabelIdentity::new(label.as_ref()).unwrap(),
                                ),
                            ),
                        ),
                    }
                    .to_bytes(),
                    bytes::Bytes::from_static(b"corrupt labeled-neighbor bitmap"),
                )
                .await
                .expect("corrupt labeled-neighbor fixture persists");

            assert!(matches!(
                ExecutionContext::new(&db, ParamBindings::default())
                    .shortest_path_labeled_neighbors(7, path_direction, &label)
                    .await,
                Err(HelixDbError::Encoding(_))
            ));
        }

        db.close().await.expect("test database closes");
    }
}
