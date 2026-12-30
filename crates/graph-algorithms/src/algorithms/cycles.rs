use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::num::NonZeroUsize;

use serde::{Deserialize, Serialize};

use super::TraversalDirection;
use crate::{EdgeId, Graph, NodeId};

/// Bounded cycle-enumeration options.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CycleOptions {
    /// Maximum number of edges in a returned cycle.
    pub length_bound: NonZeroUsize,
    /// Optional output cap.
    pub max_cycles: Option<NonZeroUsize>,
}

/// One canonical simple cycle. The first node is not repeated at the end.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cycle {
    /// Canonically rotated node sequence.
    pub node_ids: Vec<NodeId>,
    /// One representative edge per adjacent node pair, including the closing
    /// edge from the last node to the first.
    pub edge_ids: Vec<EdgeId>,
}

/// Bounded cycle output and truncation state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CycleResult {
    /// Cycles in canonical deterministic order.
    pub cycles: Vec<Cycle>,
    /// True only when a cycle was found and left out because `max_cycles` was
    /// already full. A cap filled exactly still returns every cycle, so this
    /// stays false.
    pub truncated: bool,
}

impl Graph {
    /// Enumerate bounded simple cycles with in-search pruning.
    pub fn simple_cycles(&self, options: CycleOptions) -> CycleResult {
        let components = if self.is_directed() {
            self.strongly_connected_components()
        } else {
            self.connected_components()
        };
        let mut canonical = BTreeMap::<Vec<NodeId>, Vec<EdgeId>>::new();
        let mut truncated = false;
        for component in components {
            if component.len() == 1 {
                let node = component[0];
                let has_self_loop = self
                    .arcs(node, TraversalDirection::Out)
                    .any(|arc| arc.neighbor == node);
                if !has_self_loop {
                    continue;
                }
            }
            let component_set = component.iter().copied().collect::<BTreeSet<_>>();
            for start in &component {
                let mut in_path = vec![false; self.node_count()];
                in_path[*start] = true;
                let mut path_nodes = vec![*start];
                let mut path_edges = Vec::new();
                if self.enumerate_cycles_from(
                    *start,
                    *start,
                    &component_set,
                    options,
                    &mut in_path,
                    &mut path_nodes,
                    &mut path_edges,
                    &mut canonical,
                ) {
                    truncated = true;
                    break;
                }
            }
            if truncated {
                break;
            }
        }
        CycleResult {
            cycles: canonical
                .into_iter()
                .map(|(node_ids, edge_ids)| Cycle { node_ids, edge_ids })
                .collect(),
            truncated,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn enumerate_cycles_from(
        &self,
        start: usize,
        current: usize,
        component: &BTreeSet<usize>,
        options: CycleOptions,
        in_path: &mut [bool],
        path_nodes: &mut Vec<usize>,
        path_edges: &mut Vec<usize>,
        canonical: &mut BTreeMap<Vec<NodeId>, Vec<EdgeId>>,
    ) -> bool {
        let direction = if self.is_directed() {
            TraversalDirection::Out
        } else {
            TraversalDirection::Both
        };
        for arc in self.arcs(current, direction) {
            if !component.contains(&arc.neighbor) || path_edges.contains(&arc.edge) {
                continue;
            }
            if arc.neighbor == start {
                let cycle_len = path_edges.len() + 1;
                if cycle_len <= options.length_bound.get() {
                    path_edges.push(arc.edge);
                    let (nodes, edges) = self.canonical_cycle(path_nodes, path_edges);
                    path_edges.pop();
                    match canonical.get_mut(&nodes) {
                        Some(existing) if edges < *existing => *existing = edges,
                        Some(_) => {}
                        None => {
                            // Truncation means a cycle existed that we did not
                            // return. Filling the cap exactly is a complete
                            // answer, so only a *further* distinct cycle stops
                            // enumeration, and that one is left out.
                            if options
                                .max_cycles
                                .is_some_and(|limit| canonical.len() >= limit.get())
                            {
                                return true;
                            }
                            canonical.insert(nodes, edges);
                        }
                    }
                }
                continue;
            }
            if in_path[arc.neighbor] || path_edges.len() + 1 >= options.length_bound.get() {
                continue;
            }
            in_path[arc.neighbor] = true;
            path_nodes.push(arc.neighbor);
            path_edges.push(arc.edge);
            let stop = self.enumerate_cycles_from(
                start,
                arc.neighbor,
                component,
                options,
                in_path,
                path_nodes,
                path_edges,
                canonical,
            );
            path_edges.pop();
            path_nodes.pop();
            in_path[arc.neighbor] = false;
            if stop {
                return true;
            }
        }
        false
    }

    fn canonical_cycle(
        &self,
        path_nodes: &[usize],
        path_edges: &[usize],
    ) -> (Vec<NodeId>, Vec<EdgeId>) {
        let nodes = path_nodes
            .iter()
            .map(|node| self.node_id(*node).clone())
            .collect::<Vec<_>>();
        let edges = path_edges
            .iter()
            .map(|edge| self.edge_at(*edge).id.clone())
            .collect::<Vec<_>>();
        let mut candidates = rotations(&nodes, &edges);
        if !self.is_directed() {
            let reverse_nodes = nodes.iter().cloned().rev().collect::<Vec<_>>();
            let edge_count = edges.len();
            let reverse_edges = (0..edge_count)
                .map(|index| edges[(edge_count + edge_count - 2 - index) % edge_count].clone())
                .collect::<Vec<_>>();
            candidates.extend(rotations(&reverse_nodes, &reverse_edges));
        }
        candidates
            .into_iter()
            .min()
            .expect("a cycle always has at least one rotation")
    }

    fn connected_components(&self) -> Vec<Vec<usize>> {
        let mut visited = vec![false; self.node_count()];
        let mut components = Vec::new();
        for start in 0..self.node_count() {
            if visited[start] {
                continue;
            }
            visited[start] = true;
            let mut queue = VecDeque::from([start]);
            let mut component = Vec::new();
            while let Some(node) = queue.pop_front() {
                component.push(node);
                for arc in self.arcs(node, TraversalDirection::Both) {
                    if !visited[arc.neighbor] {
                        visited[arc.neighbor] = true;
                        queue.push_back(arc.neighbor);
                    }
                }
            }
            components.push(component);
        }
        components
    }

    fn strongly_connected_components(&self) -> Vec<Vec<usize>> {
        let node_count = self.node_count();
        let mut next_index = 0;
        let mut indexes = vec![None::<usize>; node_count];
        let mut lowlinks = vec![0; node_count];
        let mut stack = Vec::new();
        let mut on_stack = vec![false; node_count];
        let mut components = Vec::new();
        // Tarjan's search keeps its own frames, each a node and its unvisited
        // out-arcs, so its depth is bounded by memory rather than by the
        // thread stack: a recursive search overflows it on a long chain.
        let mut frames = Vec::new();
        for root in 0..node_count {
            if indexes[root].is_some() {
                continue;
            }
            let mut entering = Some(root);
            loop {
                if let Some(node) = entering.take() {
                    indexes[node] = Some(next_index);
                    lowlinks[node] = next_index;
                    next_index += 1;
                    stack.push(node);
                    on_stack[node] = true;
                    frames.push((node, self.arcs(node, TraversalDirection::Out)));
                }
                let Some((node, arcs)) = frames.last_mut() else {
                    break;
                };
                let node = *node;
                if let Some(arc) = arcs.next() {
                    match indexes[arc.neighbor] {
                        None => entering = Some(arc.neighbor),
                        Some(index) if on_stack[arc.neighbor] => {
                            lowlinks[node] = lowlinks[node].min(index);
                        }
                        Some(_) => {}
                    }
                    continue;
                }
                frames.pop();
                if let Some((parent, _)) = frames.last() {
                    lowlinks[*parent] = lowlinks[*parent].min(lowlinks[node]);
                }
                if Some(lowlinks[node]) != indexes[node] {
                    continue;
                }
                let mut component = Vec::new();
                loop {
                    let member = stack.pop().expect("SCC root is on the Tarjan stack");
                    on_stack[member] = false;
                    component.push(member);
                    if member == node {
                        break;
                    }
                }
                component.sort_by(|left, right| self.node_id(*left).cmp(self.node_id(*right)));
                components.push(component);
            }
        }
        components.sort_by(|left, right| self.node_id(left[0]).cmp(self.node_id(right[0])));
        components
    }
}

fn rotations(nodes: &[NodeId], edges: &[EdgeId]) -> Vec<(Vec<NodeId>, Vec<EdgeId>)> {
    (0..nodes.len())
        .map(|offset| {
            (
                nodes[offset..]
                    .iter()
                    .chain(nodes[..offset].iter())
                    .cloned()
                    .collect(),
                edges[offset..]
                    .iter()
                    .chain(edges[..offset].iter())
                    .cloned()
                    .collect(),
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Edge, GraphKind, Node};

    #[test]
    fn directed_cycles_are_bounded_canonical_and_include_self_loops() {
        let graph = Graph::new(
            GraphKind::DiGraph,
            [Node::new("a"), Node::new("b"), Node::new("c")],
            [
                Edge::new("aa", "a", "a"),
                Edge::new("ab", "a", "b"),
                Edge::new("ba", "b", "a"),
                Edge::new("bc", "b", "c"),
                Edge::new("ca", "c", "a"),
            ],
        )
        .unwrap();
        let result = graph.simple_cycles(CycleOptions {
            length_bound: NonZeroUsize::new(2).unwrap(),
            max_cycles: None,
        });
        assert_eq!(
            result
                .cycles
                .iter()
                .map(|cycle| cycle.node_ids.clone())
                .collect::<Vec<_>>(),
            [
                vec!["a".to_string()],
                vec!["a".to_string(), "b".to_string()]
            ]
        );
        assert!(!result.truncated);
    }

    #[test]
    fn cycle_limit_stops_enumeration() {
        let graph = Graph::new(
            GraphKind::DiGraph,
            [Node::new("a"), Node::new("b")],
            [Edge::new("aa", "a", "a"), Edge::new("bb", "b", "b")],
        )
        .unwrap();
        let result = graph.simple_cycles(CycleOptions {
            length_bound: NonZeroUsize::new(1).unwrap(),
            max_cycles: NonZeroUsize::new(1),
        });
        assert_eq!(result.cycles.len(), 1);
        assert!(result.truncated);
    }

    /// A cap that is filled exactly has cut nothing off, so the result is
    /// complete and `truncated` must stay false. Only a further cycle that the
    /// cap refused counts as truncation.
    #[test]
    fn a_cap_filled_exactly_is_not_truncated() {
        let graph = Graph::new(
            GraphKind::DiGraph,
            [Node::new("a"), Node::new("b")],
            [Edge::new("aa", "a", "a"), Edge::new("bb", "b", "b")],
        )
        .unwrap();

        let uncapped = graph.simple_cycles(CycleOptions {
            length_bound: NonZeroUsize::new(1).unwrap(),
            max_cycles: None,
        });
        assert_eq!(uncapped.cycles.len(), 2);
        assert!(!uncapped.truncated);

        let exact = graph.simple_cycles(CycleOptions {
            length_bound: NonZeroUsize::new(1).unwrap(),
            max_cycles: NonZeroUsize::new(2),
        });
        assert_eq!(exact.cycles, uncapped.cycles);
        assert!(
            !exact.truncated,
            "a cap of two over exactly two cycles returned everything"
        );

        // One under the true count still truncates, and returns one fewer.
        let capped = graph.simple_cycles(CycleOptions {
            length_bound: NonZeroUsize::new(1).unwrap(),
            max_cycles: NonZeroUsize::new(1),
        });
        assert_eq!(capped.cycles.len(), 1);
        assert!(capped.truncated);
    }

    #[test]
    fn undirected_reverse_cycles_deduplicate() {
        let graph = Graph::new(
            GraphKind::Graph,
            [Node::new("a"), Node::new("b"), Node::new("c")],
            [
                Edge::new("ab", "a", "b"),
                Edge::new("bc", "b", "c"),
                Edge::new("ca", "c", "a"),
            ],
        )
        .unwrap();
        let result = graph.simple_cycles(CycleOptions {
            length_bound: NonZeroUsize::new(3).unwrap(),
            max_cycles: None,
        });
        assert!(result.cycles.iter().any(|cycle| cycle.node_ids.len() == 3));
    }

    #[test]
    fn undirected_two_cycle_requires_distinct_parallel_edges() {
        let simple = Graph::new(
            GraphKind::Graph,
            [Node::new("a"), Node::new("b")],
            [Edge::new("ab", "a", "b")],
        )
        .unwrap();
        assert!(simple
            .simple_cycles(CycleOptions {
                length_bound: NonZeroUsize::new(2).unwrap(),
                max_cycles: None,
            })
            .cycles
            .is_empty());

        let parallel = Graph::new(
            GraphKind::MultiGraph,
            [Node::new("a"), Node::new("b")],
            [Edge::new("one", "a", "b"), Edge::new("two", "a", "b")],
        )
        .unwrap();
        let result = parallel.simple_cycles(CycleOptions {
            length_bound: NonZeroUsize::new(2).unwrap(),
            max_cycles: None,
        });
        assert_eq!(result.cycles.len(), 1);
        assert_eq!(result.cycles[0].node_ids, ["a", "b"]);
        assert_eq!(result.cycles[0].edge_ids.len(), 2);
    }

    /// A long directed chain is ordinary input (a dependency or event graph),
    /// and finding its strongly connected components must not recurse once per
    /// node: that overflows the stack and aborts the process.
    #[test]
    fn long_directed_chain_does_not_overflow_the_stack() {
        const LENGTH: usize = 100_000;
        let id = |index: usize| format!("n{index:06}");
        let nodes = (0..LENGTH).map(|index| Node::new(id(index)));
        let edges = (1..LENGTH)
            .map(|index| Edge::new(format!("e{index:06}"), id(index - 1), id(index)))
            .chain([Edge::new("back", id(LENGTH - 1), id(LENGTH - 2))]);
        let graph = Graph::new(GraphKind::DiGraph, nodes, edges).unwrap();
        let result = graph.simple_cycles(CycleOptions {
            length_bound: NonZeroUsize::new(3).unwrap(),
            max_cycles: None,
        });
        assert_eq!(
            result
                .cycles
                .iter()
                .map(|cycle| cycle.node_ids.clone())
                .collect::<Vec<_>>(),
            [vec![id(LENGTH - 2), id(LENGTH - 1)]]
        );
        assert!(!result.truncated);
    }

    /// Two nodes share a strongly connected component exactly when each
    /// reaches the other, so the components must match a reachability check.
    #[test]
    fn strongly_connected_components_match_mutual_reachability() {
        let mut seed = 0x5eed_u64;
        for _ in 0..200 {
            let node_count = 1 + (crate::algorithms::louvain::next_random(&mut seed) % 9) as usize;
            let id = |index: usize| format!("n{index}");
            let mut pairs = BTreeSet::new();
            for _ in 0..crate::algorithms::louvain::next_random(&mut seed) % 20 {
                let source =
                    crate::algorithms::louvain::next_random(&mut seed) as usize % node_count;
                let target =
                    crate::algorithms::louvain::next_random(&mut seed) as usize % node_count;
                pairs.insert((source, target));
            }
            let graph = Graph::new(
                GraphKind::DiGraph,
                (0..node_count).map(|index| Node::new(id(index))),
                pairs.iter().map(|(source, target)| {
                    Edge::new(format!("{source}-{target}"), id(*source), id(*target))
                }),
            )
            .unwrap();
            let mut reaches = vec![vec![false; node_count]; node_count];
            for (from, row) in reaches.iter_mut().enumerate() {
                let mut queue = VecDeque::from([from]);
                row[from] = true;
                while let Some(node) = queue.pop_front() {
                    for arc in graph.arcs(node, TraversalDirection::Out) {
                        if !row[arc.neighbor] {
                            row[arc.neighbor] = true;
                            queue.push_back(arc.neighbor);
                        }
                    }
                }
            }
            let mut component_of = vec![usize::MAX; node_count];
            for (component_index, component) in
                graph.strongly_connected_components().iter().enumerate()
            {
                for node in component {
                    assert_eq!(
                        component_of[*node],
                        usize::MAX,
                        "a node is in one component"
                    );
                    component_of[*node] = component_index;
                }
            }
            assert!(
                component_of
                    .iter()
                    .all(|component| *component != usize::MAX),
                "every node is in a component"
            );
            for left in 0..node_count {
                for right in 0..node_count {
                    assert_eq!(
                        component_of[left] == component_of[right],
                        reaches[left][right] && reaches[right][left],
                    );
                }
            }
        }
    }
}
