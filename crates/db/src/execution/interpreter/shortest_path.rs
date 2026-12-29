//! Shortest-path execution.
//!
//! The planner validates the static payload. Runtime execution resolves each
//! endpoint to exactly one existing node, then runs an unweighted
//! bidirectional breadth-first search over adjacency data or label-neighbor
//! indexes. One side walks `direction` out of the source, the other walks the
//! reverse direction out of the target, and each step expands the smaller
//! frontier by one whole level. Work then follows the two balls around the
//! endpoints until they meet, not the source's whole component:
//!
//! - a target nothing can enter (no incoming edge for `Out`, no outgoing edge
//!   for `In`, no edge for `Both`, all within the label filter), or a source
//!   nothing can leave, ends the search on an edge count, before any neighbor
//!   list is read;
//! - a target in another component ends once its own side runs dry;
//! - an endpoint's first expansion is priced by its edge count, so a hub
//!   endpoint waits until the other side's frontier outgrows it, and is
//!   usually reached by that side instead of expanded.
//!
//! # Path choice
//!
//! Among the shortest paths of at most `max_depth` hops, the result is the one
//! whose node ids, read from the source, are lexicographically smallest. A
//! one-sided search that visits neighbors in ascending id order and keeps each
//! node's first discoverer as its parent returns exactly that path, and the
//! bidirectional search keeps it:
//!
//! - the forward side is that one-sided search, so each forward node's parent
//!   chain is its smallest path from the source;
//! - the backward side records, for each node it reaches, the smallest
//!   neighbor one hop closer to the target;
//! - the sides first meet on the newest forward level, where every meeting
//!   node lies on a shortest path. The meeting node first in forward visiting
//!   order has the smallest prefix, and its smallest next hops give the
//!   smallest suffix.

use std::collections::hash_map::Entry;
use std::collections::{BTreeSet, HashMap};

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
        let label = plan.label.as_ref();
        // Each endpoint's edge count, read without listing its neighbors. Zero
        // on either side means no path. Otherwise it is the size of that
        // side's first level, so the first step expands the endpoint with
        // fewer edges and a hub endpoint is left for the other side to reach.
        self.check_execution_deadline()?;
        let target_edges = self
            .shortest_path_edge_count(target, label, reverse)
            .await?;
        if target_edges == 0 {
            return Ok(ExecutionValue::Scalars(Vec::new()));
        }
        let source_edges = self
            .shortest_path_edge_count(source, label, plan.direction)
            .await?;
        if source_edges == 0 {
            return Ok(ExecutionValue::Scalars(Vec::new()));
        }

        // Forward side: every node reached from the source, mapped to the node
        // that reached it first, its distance from the source and its position
        // in that level's visiting order. The source maps to itself.
        let mut parent = HashMap::from([(source, (source, 0_usize, 0_usize))]);
        // The newest forward level, in the order the one-sided search visits it.
        let mut forward_level = vec![source];
        let mut forward_radius = 0_usize;
        // Backward side: every node that reaches the target, mapped to its
        // distance to the target and its smallest neighbor one hop closer.
        let mut toward_target = HashMap::from([(target, (0_usize, target))]);
        let mut backward_level = vec![target];
        let mut backward_radius = 0_usize;

        let meeting = loop {
            self.check_execution_deadline()?;
            if forward_radius + backward_radius == plan.max_depth.get()
                || forward_level.is_empty()
                || backward_level.is_empty()
            {
                return Ok(ExecutionValue::Scalars(Vec::new()));
            }
            // The smaller frontier goes next, ties to the target side. An
            // endpoint not yet expanded is priced by its edge count instead.
            // Later levels are priced by node count, not by their nodes'
            // degrees, which would cost a read per node: a small level of hubs
            // can still be expanded ahead of a larger level of leaves.
            let forward_size = match forward_radius {
                0 => source_edges,
                _ => forward_level.len() as u64,
            };
            let backward_size = match backward_radius {
                0 => target_edges,
                _ => backward_level.len() as u64,
            };
            if backward_size <= forward_size {
                // Expand the whole level: a node's smallest next hop is only
                // known once every node one hop closer has listed it.
                backward_radius += 1;
                let mut next = Vec::new();
                for current in std::mem::take(&mut backward_level) {
                    self.check_execution_deadline()?;
                    for neighbor in self
                        .shortest_path_neighbors(current, label, reverse)
                        .await?
                    {
                        self.check_execution_deadline()?;
                        tokio::task::consume_budget().await;
                        match toward_target.entry(neighbor) {
                            Entry::Vacant(entry) => {
                                entry.insert((backward_radius, current));
                                next.push(neighbor);
                            }
                            Entry::Occupied(mut entry) => {
                                let (distance, hop) = entry.get_mut();
                                if *distance == backward_radius {
                                    *hop = (*hop).min(current);
                                }
                            }
                        }
                    }
                }
                // Only a node this step reached can meet the forward side, and
                // only on its newest level (the sides were disjoint before).
                // The meeting node first in visiting order has the smallest
                // prefix.
                let meeting = next
                    .iter()
                    .filter_map(|node| {
                        let (_, distance, position) = parent.get(node)?;
                        debug_assert_eq!(*distance, forward_radius);
                        Some((*position, *node))
                    })
                    .min()
                    .map(|(_, node)| node);
                backward_level = next;
                match meeting {
                    Some(meeting) => break meeting,
                    None => continue,
                }
            }

            // The first meeting node the forward side reaches has the smallest
            // prefix, so the level can stop there, exactly as the one-sided
            // search stopped at the target.
            forward_radius += 1;
            let mut next = Vec::new();
            let mut meeting = None;
            'level: for current in std::mem::take(&mut forward_level) {
                self.check_execution_deadline()?;
                for neighbor in self
                    .shortest_path_neighbors(current, label, plan.direction)
                    .await?
                {
                    self.check_execution_deadline()?;
                    tokio::task::consume_budget().await;
                    let Entry::Vacant(entry) = parent.entry(neighbor) else {
                        continue;
                    };
                    entry.insert((current, forward_radius, next.len()));
                    if toward_target.contains_key(&neighbor) {
                        meeting = Some(neighbor);
                        break 'level;
                    }
                    next.push(neighbor);
                }
            }
            forward_level = next;
            match meeting {
                Some(meeting) => break meeting,
                None => continue,
            }
        };

        // Prefix: the meeting node's first-discoverer chain back to the source.
        let mut path = vec![meeting];
        let mut current = meeting;
        while current != source {
            self.check_execution_deadline()?;
            let Some((previous, _, _)) = parent.get(&current).copied() else {
                return Err(HelixDbError::InvariantViolation(
                    "shortest path parent chain is incomplete".to_string(),
                ));
            };
            current = previous;
            path.push(current);
        }
        path.reverse();
        // Suffix: smallest next hops from the meeting node to the target.
        let mut current = meeting;
        while current != target {
            self.check_execution_deadline()?;
            let Some((_, next)) = toward_target.get(&current).copied() else {
                return Err(HelixDbError::InvariantViolation(
                    "shortest path next-hop chain is incomplete".to_string(),
                ));
            };
            current = next;
            path.push(current);
        }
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
    use std::collections::{BTreeMap, VecDeque};
    use std::num::NonZeroUsize;

    use helix_planner::context::ParamBindings;
    use proptest::prelude::*;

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

        // A source without edges ends on the target and source edge counts.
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

    /// The one-sided search this module ran before the bidirectional one,
    /// kept as the oracle for path choice.
    async fn one_sided_reference(db: &crate::HelixDB, plan: &ir::ShortestPathPlan) -> Vec<u64> {
        let context = ExecutionContext::new(db, ParamBindings::default());
        let (NodeRef::Ids(source), NodeRef::Ids(target)) = (&plan.source, &plan.target) else {
            panic!("oracle plans use literal ids");
        };
        let (source, target) = (source[0], target[0]);
        if source == target {
            return vec![source];
        }
        let mut queue = VecDeque::from([source]);
        let mut visited = BTreeSet::from([source]);
        let mut predecessor = BTreeMap::new();
        for _ in 0..plan.max_depth.get() {
            for _ in 0..queue.len() {
                let current = queue.pop_front().expect("level length bounds the pops");
                for neighbor in context
                    .shortest_path_neighbors(current, plan.label.as_ref(), plan.direction)
                    .await
                    .unwrap()
                {
                    if !visited.insert(neighbor) {
                        continue;
                    }
                    predecessor.insert(neighbor, current);
                    if neighbor == target {
                        let mut path = vec![target];
                        while let Some(previous) = predecessor.get(path.last().unwrap()) {
                            path.push(*previous);
                        }
                        path.reverse();
                        return path;
                    }
                    queue.push_back(neighbor);
                }
            }
        }
        Vec::new()
    }

    /// A small labeled multigraph by node index: repeated triples are parallel
    /// edges, `from == to` is a self-loop, and sparse draws leave disconnected
    /// parts.
    #[derive(Debug, Clone)]
    struct RandomGraph {
        nodes: usize,
        edges: Vec<(usize, usize, &'static str)>,
    }

    fn random_graph() -> impl Strategy<Value = RandomGraph> {
        (2_usize..9).prop_flat_map(|nodes| {
            (
                proptest::collection::vec(
                    (0..nodes, 0..nodes, prop_oneof![Just("A"), Just("B")]),
                    0..20,
                ),
                proptest::option::of((0..nodes, any::<bool>())),
            )
                .prop_map(move |(mut edges, hub)| {
                    // A hub links to (or from) every node, self included.
                    edges.extend(hub.into_iter().flat_map(|(hub, outward)| {
                        (0..nodes).map(move |other| {
                            if outward {
                                (hub, other, "A")
                            } else {
                                (other, hub, "A")
                            }
                        })
                    }));
                    RandomGraph { nodes, edges }
                })
        })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(32))]

        #[test]
        fn bidirectional_search_matches_the_one_sided_search(graph in random_graph()) {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let db = test_support::open_db("shortest-path-oracle").await;
                let ids = add_nodes(&db, graph.nodes).await;
                for (from, to, label) in &graph.edges {
                    test_support::add_edge(&db, ids[*from], ids[*to], label).await;
                }
                for source in &ids {
                    for target in &ids {
                        for direction in [
                            ShortestPathDirection::Out,
                            ShortestPathDirection::In,
                            ShortestPathDirection::Both,
                        ] {
                            for label in [None, Some("A"), Some("B")] {
                                for max_depth in [1, 2, graph.nodes] {
                                    let plan =
                                        search_plan(*source, *target, label, direction, max_depth);
                                    assert_eq!(
                                        run_counted(&db, &plan).await.0,
                                        one_sided_reference(&db, &plan).await,
                                        "{plan:?} on {graph:?} with ids {ids:?}"
                                    );
                                }
                            }
                        }
                    }
                }
                db.close().await.expect("test database closes");
            });
        }
    }

    #[tokio::test]
    async fn shortest_path_work_does_not_grow_with_the_source_component() {
        for component_size in [8, 64] {
            let db = test_support::open_db("shortest-path-component-work").await;
            let ring = add_nodes(&db, component_size).await;
            let [hub, leaf, island_a, island_b, island_c] = add_nodes(&db, 5).await[..] else {
                panic!("five probe nodes");
            };
            // Ring plus `i -> 2i` chords: every ring node is a few hops away.
            for (index, from) in ring.iter().enumerate() {
                test_support::add_edge(&db, *from, ring[(index + 1) % component_size], "LINK")
                    .await;
                test_support::add_edge(&db, *from, ring[(2 * index) % component_size], "LINK")
                    .await;
                test_support::add_edge(&db, hub, *from, "LINK").await;
            }
            let last = ring[component_size - 1];
            test_support::add_edge(&db, last, leaf, "LINK").await;
            test_support::add_edge(&db, island_a, island_b, "LINK").await;
            test_support::add_edge(&db, island_b, island_c, "LINK").await;
            test_support::add_edge(&db, island_c, island_a, "LINK").await;
            let depth = component_size * 2;

            // Every count below is two endpoint edge counts plus expansions.
            // A target in another component: its own three-node cycle runs dry.
            for source in [ring[0], hub] {
                let plan = search_plan(source, island_a, None, ShortestPathDirection::Out, depth);
                assert_eq!(run_counted(&db, &plan).await, (Vec::new(), 2 + 3));
            }
            // A hub source is never expanded: the target side reaches it.
            let plan = search_plan(hub, leaf, Some("LINK"), ShortestPathDirection::Out, depth);
            assert_eq!(
                run_counted(&db, &plan).await,
                (vec![hub, last, leaf], 2 + 2)
            );
            // Nor is a hub target: the source side reaches it.
            let plan = search_plan(leaf, hub, None, ShortestPathDirection::In, depth);
            assert_eq!(
                run_counted(&db, &plan).await,
                (vec![leaf, last, hub], 2 + 2)
            );
            db.close().await.expect("test database closes");
        }
    }

    #[tokio::test]
    async fn shortest_path_keeps_the_smallest_prefix_over_the_smallest_suffix() {
        let db = test_support::open_db("shortest-path-smallest-prefix").await;
        let [source, x1, x2, y1, y2, target] = add_nodes(&db, 6).await[..] else {
            panic!("six nodes");
        };
        for (from, to) in [
            (source, x2),
            (source, x1),
            (x1, y2),
            (x2, y1),
            (y1, target),
            (y2, target),
        ] {
            test_support::add_edge(&db, from, to, "LINK").await;
        }
        // Both sides meet on the `x` level: `x1` wins although `y1 < y2`.
        let plan = search_plan(source, target, None, ShortestPathDirection::Out, 3);
        assert_eq!(
            run_counted(&db, &plan).await.0,
            vec![source, x1, y2, target]
        );
        assert_eq!(
            one_sided_reference(&db, &plan).await,
            vec![source, x1, y2, target]
        );
        // One hop short of the path, no answer.
        let plan = search_plan(source, target, None, ShortestPathDirection::Out, 2);
        assert_eq!(run_counted(&db, &plan).await.0, Vec::<u64>::new());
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
