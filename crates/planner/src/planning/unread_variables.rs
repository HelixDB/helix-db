//! Batch-wide variable liveness, applied to native AST entries before they
//! are lowered.
//!
//! Every entry of a batch shares one variable map, and only the batch's
//! `returning` names leave it. A variable a step writes is therefore live
//! exactly while some step, condition or return anywhere in the batch reads
//! its name. Two rewrites follow from that:
//!
//! - **Unread captures.** An `as()` or `store()` whose name nothing reads
//!   only copies its stream into the map, so it is removed. The pull planner
//!   ends a streaming region at every capture, so removing it lets a later
//!   `limit` or `count` stop the source early.
//! - **Inlined variables.** An unreturned named entry whose every read is the
//!   `n(var)`/`e(var)` source of a later entry is replaced by its traversal at
//!   each of those sources. The consumers then plan the source directly (a
//!   label count, a limited scan, an index walk) instead of reading a fully
//!   materialized list. This is only done when it returns exactly what the
//!   variable returned and costs no more than materializing it; see
//!   [`Inlining`].
//!
//! # Examples
//!
//! ```
//! use helix_ast::batch::read_batch;
//! use helix_ast::graph::NodeRef;
//! use helix_ast::traversal::g;
//! use helix_planner::{context, exec, ir, planning};
//!
//! // `u` is never read, so the capture goes and the scan streams into the
//! // expansion and the limit.
//! let batch = read_batch()
//!     .var_as(
//!         "r",
//!         g().n_with_label("User").as_("u").out(Some("FOLLOWS")).limit(10_usize).id(),
//!     )
//!     .returning(["r"]);
//! let plan = planning::plan_read_batch(&batch, &context::PlannerContext::default()).unwrap();
//! assert!(!plan.steps().iter().any(|step| matches!(step.op, exec::ExecOp::Variable { .. })));
//!
//! // `users` is only read as the source of a count and a page, so both read
//! // the label themselves and no step materializes `users`.
//! let batch = read_batch()
//!     .var_as("users", g().n_with_label("User"))
//!     .var_as("total", g().n(NodeRef::var("users")).count())
//!     .var_as("page", g().n(NodeRef::var("users")).limit(10_usize).id())
//!     .returning(["total", "page"]);
//! let plan = planning::plan_read_batch(&batch, &context::PlannerContext::default()).unwrap();
//! assert!(!plan.steps().iter().any(|step| matches!(
//!     &step.output,
//!     ir::BatchOutputPlan::Bind(name) if name.as_ref() == "users"
//! )));
//! ```

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use helix_ast::batch::{BatchCondition, BatchEntry, NamedQuery};
use helix_ast::graph::{EdgeRef, NodeRef};
use helix_ast::traversal::AstNode;

/// Rewrites `entries` so unread captures and inlinable variables stream.
///
/// Returns the entries unchanged, without copying them, when neither
/// rewrite applies, which is the common case.
pub(super) fn streaming_entries<'a>(
    entries: &'a [BatchEntry],
    returns: &[String],
) -> Cow<'a, [BatchEntry]> {
    let usage = Usage::of(entries, returns);
    let unread = usage.unread_captures();
    let mut rewritten = if unread.is_empty() {
        let inlinings = Inlining::find(entries, &usage);
        if inlinings.is_empty() {
            return Cow::Borrowed(entries);
        }
        Inlining::apply(entries.to_vec(), inlinings)
    } else {
        entries
            .iter()
            .cloned()
            .map(|mut entry| {
                without_captures(&mut entry, &unread);
                entry
            })
            .collect()
    };
    // Inlining one variable can make the entry it was inlined into inlinable
    // in turn (`a` read by `b` read by `r`), so repeat until nothing changes.
    // Each round removes at least one entry, so this ends.
    loop {
        let usage = Usage::of(&rewritten, returns);
        let inlinings = Inlining::find(&rewritten, &usage);
        if inlinings.is_empty() {
            return Cow::Owned(rewritten);
        }
        rewritten = Inlining::apply(rewritten, inlinings);
    }
}

/// Whether a stream holds nodes or edges.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Element {
    Node,
    Edge,
}

/// One read of the variable map.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Read<'a> {
    /// `n(var)` or `e(var)`: the variable's elements become a new stream.
    Source(Element, &'a str),
    /// Any other read: `select`, `within`, `without`, `inject`, a mutation or
    /// path endpoint.
    Other(&'a str),
}

impl<'a> Read<'a> {
    const fn name(self) -> &'a str {
        match self {
            Self::Source(_, name) | Self::Other(name) => name,
        }
    }
}

/// The input, nested sub-traversal roots and direct variable reads of one
/// step. `$deref`, `$optional`, `$iter` and the optional `mut` pick shared or
/// mutable access, so one exhaustive match serves both walks and a new step
/// must say what it reads before the crate compiles.
macro_rules! step_parts {
    ($node:expr, $deref:path, $optional:ident, $iter:ident $(, $mutable:tt)?) => {
        match $node {
            AstNode::Nodes { reference } => (
                None,
                Vec::new(),
                [node_var(reference).map(|name| Read::Source(Element::Node, name)), None],
            ),
            AstNode::Edges { reference } => (
                None,
                Vec::new(),
                [edge_var(reference).map(|name| Read::Source(Element::Edge, name)), None],
            ),
            AstNode::ShortestPath { source, target, .. } => (
                None,
                Vec::new(),
                [node_var(source).map(Read::Other), node_var(target).map(Read::Other)],
            ),
            AstNode::Context
            | AstNode::NodesWhere { .. }
            | AstNode::EdgesWhere { .. }
            | AstNode::VectorSearchNodes { .. }
            | AstNode::TextSearchNodes { .. }
            | AstNode::VectorSearchEdges { .. }
            | AstNode::TextSearchEdges { .. }
            | AstNode::CreateIndex { .. }
            | AstNode::DropIndex { .. }
            | AstNode::GetIndexOperation { .. }
            | AstNode::RetryIndexOperation { .. }
            | AstNode::AbortIndexOperation { .. } => (None, Vec::new(), [None, None]),
            AstNode::Within { input, variable }
            | AstNode::Without { input, variable }
            | AstNode::Select {
                input,
                name: variable,
            } => (
                Some($deref(input)),
                Vec::new(),
                [Some(Read::Other(variable.as_str())), None],
            ),
            AstNode::Inject { input, variable } => (
                input.$optional(),
                Vec::new(),
                [Some(Read::Other(variable.as_str())), None],
            ),
            AstNode::AddE { input, to, .. }
            | AstNode::DropEdge { input, to }
            | AstNode::DropEdgeLabeled { input, to, .. } => (
                Some($deref(input)),
                Vec::new(),
                [node_var(to).map(Read::Other), None],
            ),
            AstNode::DropEdgeById { input, edges } => (
                input.$optional(),
                Vec::new(),
                [edge_var(edges).map(Read::Other), None],
            ),
            AstNode::AddN { input, .. } => (input.$optional(), Vec::new(), [None, None]),
            AstNode::TextSearchNodesWithin { input, .. }
            | AstNode::TextSearchEdgesWithin { input, .. }
            | AstNode::GrepNodesWithin { input, .. }
            | AstNode::GrepEdgesWithin { input, .. }
            | AstNode::VectorSearchNodesWithin { input, .. }
            | AstNode::VectorSearchEdgesWithin { input, .. }
            | AstNode::Out { input, .. }
            | AstNode::In { input, .. }
            | AstNode::Both { input, .. }
            | AstNode::OutE { input, .. }
            | AstNode::InE { input, .. }
            | AstNode::BothE { input, .. }
            | AstNode::OutN { input }
            | AstNode::InN { input }
            | AstNode::OtherN { input }
            | AstNode::Has { input, .. }
            | AstNode::HasLabel { input, .. }
            | AstNode::HasKey { input, .. }
            | AstNode::Where { input, .. }
            | AstNode::Dedup { input }
            | AstNode::EdgeHas { input, .. }
            | AstNode::EdgeHasLabel { input, .. }
            | AstNode::Limit { input, .. }
            | AstNode::Skip { input, .. }
            | AstNode::Range { input, .. }
            | AstNode::As { input, .. }
            | AstNode::Store { input, .. }
            | AstNode::Bind { input, .. }
            | AstNode::Count { input }
            | AstNode::Exists { input }
            | AstNode::Id { input }
            | AstNode::Label { input }
            | AstNode::Values { input, .. }
            | AstNode::ValueMap { input, .. }
            | AstNode::Project { input, .. }
            | AstNode::ProjectBindings { input, .. }
            | AstNode::EdgeProperties { input }
            | AstNode::SetProperty { input, .. }
            | AstNode::RemoveProperty { input, .. }
            | AstNode::Drop { input }
            | AstNode::OrderBy { input, .. }
            | AstNode::OrderByMultiple { input, .. }
            | AstNode::Group { input, .. }
            | AstNode::GroupCount { input, .. }
            | AstNode::AggregateBy { input, .. }
            | AstNode::Fold { input }
            | AstNode::Unfold { input }
            | AstNode::Path { input }
            | AstNode::SimplePath { input }
            | AstNode::WithSack { input, .. }
            | AstNode::SackSet { input, .. }
            | AstNode::SackAdd { input, .. }
            | AstNode::SackGet { input } => (Some($deref(input)), Vec::new(), [None, None]),
            AstNode::Repeat { input, config } => (
                Some($deref(input)),
                vec![$deref(&$($mutable)? config.traversal.root)],
                [None, None],
            ),
            AstNode::Union { input, traversals } | AstNode::Coalesce { input, traversals } => (
                Some($deref(input)),
                traversals
                    .$iter()
                    .map(|traversal| $deref(&$($mutable)? traversal.root))
                    .collect(),
                [None, None],
            ),
            AstNode::Choose {
                input,
                then_traversal,
                else_traversal,
                ..
            } => (
                Some($deref(input)),
                std::iter::once(then_traversal)
                    .chain(else_traversal.$iter())
                    .map(|traversal| $deref(&$($mutable)? traversal.root))
                    .collect(),
                [None, None],
            ),
            AstNode::Optional { input, traversal } => (
                Some($deref(input)),
                vec![$deref(&$($mutable)? traversal.root)],
                [None, None],
            ),
        }
    };
}

fn node_var(reference: &NodeRef) -> Option<&str> {
    match reference {
        NodeRef::Var(name) => Some(name.as_str()),
        NodeRef::All | NodeRef::Ids(_) | NodeRef::Param(_) => None,
    }
}

fn edge_var(reference: &EdgeRef) -> Option<&str> {
    match reference {
        EdgeRef::Var(name) => Some(name.as_str()),
        EdgeRef::All | EdgeRef::Ids(_) | EdgeRef::Param(_) => None,
    }
}

type StepParts<'a> = (Option<&'a AstNode>, Vec<&'a AstNode>, [Option<Read<'a>>; 2]);
type StepPartsMut<'a> = (Option<&'a mut AstNode>, Vec<&'a mut AstNode>);

fn step(node: &AstNode) -> StepParts<'_> {
    step_parts!(node, std::ops::Deref::deref, as_deref, iter)
}

fn step_mut(node: &mut AstNode) -> StepPartsMut<'_> {
    let (input, nested, _) = step_parts!(
        node,
        std::ops::DerefMut::deref_mut,
        as_deref_mut,
        iter_mut,
        mut
    );
    (input, nested)
}

/// Every variable read and write of a batch, by name.
#[derive(Debug, Default)]
struct Usage<'a> {
    /// Reads per name, including conditions and `returning`.
    reads: BTreeMap<&'a str, usize>,
    /// Writes per name: named entries and `as`/`store` captures.
    writes: BTreeMap<&'a str, usize>,
    /// Names written by `as`/`store`.
    captures: BTreeSet<&'a str>,
    /// Whether some entry runs only if the entry before it returned rows,
    /// which removing an entry would change.
    reads_previous_entry: bool,
}

impl<'a> Usage<'a> {
    fn of(entries: &'a [BatchEntry], returns: &'a [String]) -> Self {
        let mut usage = Self::default();
        returns
            .iter()
            .for_each(|name| *usage.reads.entry(name).or_default() += 1);
        usage.entries(entries);
        usage
    }

    fn entries(&mut self, entries: &'a [BatchEntry]) {
        entries.iter().for_each(|entry| match entry {
            BatchEntry::Query(query) => {
                let NamedQuery {
                    name,
                    root,
                    condition,
                } = query.as_ref();
                name.iter()
                    .for_each(|name| *self.writes.entry(name).or_default() += 1);
                match condition {
                    Some(
                        BatchCondition::VarNotEmpty(name)
                        | BatchCondition::VarEmpty(name)
                        | BatchCondition::VarMinSize(name, _),
                    ) => *self.reads.entry(name).or_default() += 1,
                    Some(BatchCondition::PrevNotEmpty) => self.reads_previous_entry = true,
                    None => {}
                }
                self.ast(root);
            }
            BatchEntry::ForEach { body, .. } => self.entries(body),
        });
    }

    fn ast(&mut self, node: &'a AstNode) {
        match node {
            AstNode::As { name, .. } | AstNode::Store { name, .. } => {
                *self.writes.entry(name).or_default() += 1;
                self.captures.insert(name);
            }
            _ => {}
        }
        let (input, nested, reads) = step(node);
        reads
            .into_iter()
            .flatten()
            .for_each(|read| *self.reads.entry(read.name()).or_default() += 1);
        input
            .into_iter()
            .chain(nested)
            .for_each(|child| self.ast(child));
    }

    /// Unread capture names. An empty name is kept so lowering still rejects
    /// it.
    fn unread_captures(&self) -> BTreeSet<String> {
        self.captures
            .iter()
            .filter(|name| !name.is_empty() && !self.reads.contains_key(*name))
            .map(|name| (*name).to_owned())
            .collect()
    }
}

/// Removes every `as`/`store` named in `unread` below `entry`.
fn without_captures(entry: &mut BatchEntry, unread: &BTreeSet<String>) {
    match entry {
        BatchEntry::Query(query) => without_ast_captures(&mut query.root, unread),
        BatchEntry::ForEach { body, .. } => body
            .iter_mut()
            .for_each(|entry| without_captures(entry, unread)),
    }
}

fn without_ast_captures(node: &mut AstNode, unread: &BTreeSet<String>) {
    // A capture passes its stream through unchanged, so its input takes its
    // place; repeated captures (`as("a").as("b")`) unwrap one at a time.
    while let AstNode::As { input, name } | AstNode::Store { input, name } = node
        && unread.contains(name.as_str())
    {
        let captured = std::mem::replace(input.as_mut(), AstNode::Context);
        *node = captured;
    }
    let (input, nested) = step_mut(node);
    input
        .into_iter()
        .chain(nested)
        .for_each(|child| without_ast_captures(child, unread));
}

/// The step at the bottom of `node`'s input chain: where its stream starts.
fn source(node: &AstNode) -> &AstNode {
    match step(node).0 {
        Some(input) => source(input),
        None => node,
    }
}

fn source_mut(node: &mut AstNode) -> &mut AstNode {
    if step(node).0.is_none() {
        return node;
    }
    let (Some(input), _) = step_mut(node) else {
        unreachable!("the step was just checked to have an input");
    };
    source_mut(input)
}

/// The element kind `node` streams when it is a plain element stream: a
/// non-variable source followed only by filters, expansions, dedup, windows
/// and orderings.
///
/// Such a stream carries no row annotations (`$distance`, `$score`,
/// bindings) and reads no variable, so `n(var)` over its result yields
/// exactly its rows: the same elements, in the same order, with the same
/// repeats. Any other step (searches, bindings, captures, variable reads,
/// mutations, branches, terminals) is not inlined.
fn element_stream(node: &AstNode) -> Option<Element> {
    let follows = |input: &AstNode, from: Element, to: Element| {
        (element_stream(input)? == from).then_some(to)
    };
    match node {
        AstNode::Nodes {
            reference: NodeRef::All | NodeRef::Ids(_) | NodeRef::Param(_),
        }
        | AstNode::NodesWhere { .. } => Some(Element::Node),
        AstNode::Edges {
            reference: EdgeRef::All | EdgeRef::Ids(_) | EdgeRef::Param(_),
        }
        | AstNode::EdgesWhere { .. } => Some(Element::Edge),
        AstNode::Out { input, .. } | AstNode::In { input, .. } | AstNode::Both { input, .. } => {
            follows(input, Element::Node, Element::Node)
        }
        AstNode::OutE { input, .. } | AstNode::InE { input, .. } | AstNode::BothE { input, .. } => {
            follows(input, Element::Node, Element::Edge)
        }
        AstNode::OutN { input } | AstNode::InN { input } | AstNode::OtherN { input } => {
            follows(input, Element::Edge, Element::Node)
        }
        AstNode::Has { input, .. }
        | AstNode::HasLabel { input, .. }
        | AstNode::HasKey { input, .. }
        | AstNode::Where { input, .. }
        | AstNode::Dedup { input }
        | AstNode::EdgeHas { input, .. }
        | AstNode::EdgeHasLabel { input, .. }
        | AstNode::Limit { input, .. }
        | AstNode::Skip { input, .. }
        | AstNode::Range { input, .. }
        | AstNode::OrderBy { input, .. }
        | AstNode::OrderByMultiple { input, .. } => element_stream(input),
        _ => None,
    }
}

/// How a consumer reads the source it would inline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Consumption {
    /// Stops at the first row (`exists`), in whatever order rows come.
    Probe,
    /// Stops after a window (`limit`, `range`) whose rows depend on the
    /// order the source yields them in.
    Page,
    /// May read every row: a count, a sort, a filter or an unbounded stream.
    Full,
}

impl Consumption {
    /// Classifies `root` by the first step above its source that is not a
    /// `dedup`. A filter, sort or expansion below a window can make the
    /// window read the whole source, so the window must come first.
    fn of(root: &AstNode) -> Self {
        let chain = std::iter::successors(Some(root), |node| step(node).0).collect::<Vec<_>>();
        chain
            .iter()
            .rev()
            .skip(1)
            .find(|node| !matches!(node, AstNode::Dedup { .. }))
            .map_or(Self::Full, |node| match node {
                AstNode::Exists { .. } => Self::Probe,
                AstNode::Limit { .. } | AstNode::Range { .. } => Self::Page,
                _ => Self::Full,
            })
    }
}

/// Whether `root`'s rows depend on the order its plan yields them in: a
/// window, or a sort whose ties the plan breaks.
fn order_dependent(root: &AstNode) -> bool {
    std::iter::successors(Some(root), |node| step(node).0).any(|node| {
        matches!(
            node,
            AstNode::Limit { .. }
                | AstNode::Skip { .. }
                | AstNode::Range { .. }
                | AstNode::OrderBy { .. }
                | AstNode::OrderByMultiple { .. }
        )
    })
}

/// One variable to inline: the named entry at `definition` and the entries
/// whose source reads it.
///
/// The rewrite is exact and no slower when:
///
/// - the entry is top level, unconditional and not returned, its name is
///   non-empty and written nowhere else, and its traversal is a plain
///   [`element_stream`];
/// - every read of the name is the `n(var)`/`e(var)` source of a later,
///   unconditional, read-only top-level entry of the same element kind;
/// - every entry from the definition to the last consumer is read-only, so
///   each consumer sees the graph the definition saw;
/// - no entry depends on whether the entry before it returned rows; and
/// - there is one consumer, or several that neither repeat a full read nor
///   disagree on rows: the definition has no window or sort, at most one
///   consumer is a [`Consumption::Full`] read and at most one a
///   [`Consumption::Page`]. Each consumer plans its copy on its own, so two
///   full reads would read the source twice, and two pages could each see
///   the rows in a different order and overlap or miss rows.
#[derive(Debug)]
struct Inlining {
    definition: usize,
    consumers: Vec<usize>,
}

impl Inlining {
    fn find(entries: &[BatchEntry], usage: &Usage<'_>) -> Vec<Self> {
        if usage.reads_previous_entry {
            return Vec::new();
        }
        let top_level = |index: usize| match entries.get(index) {
            Some(BatchEntry::Query(query)) => Some(query.as_ref()),
            Some(BatchEntry::ForEach { .. }) | None => None,
        };
        let read_only = |entry: &BatchEntry| match entry {
            BatchEntry::Query(query) => query.root.is_read_only(),
            BatchEntry::ForEach { body, .. } => body.iter().all(|entry| match entry {
                BatchEntry::Query(query) => query.root.is_read_only(),
                // Nested bodies are rare; treating them as writes only skips
                // inlining across them.
                BatchEntry::ForEach { .. } => false,
            }),
        };
        // Every top-level entry whose source is a variable, by that variable,
        // in one pass so each definition looks its consumers up.
        let sources = (0..entries.len())
            .filter_map(|index| match step(source(&top_level(index)?.root)).2[0]? {
                Read::Source(element, name) => Some(((element, name), index)),
                Read::Other(_) => None,
            })
            .fold(
                BTreeMap::<_, Vec<usize>>::new(),
                |mut sources, (read, index)| {
                    sources.entry(read).or_default().push(index);
                    sources
                },
            );
        (0..entries.len())
            .filter_map(|definition| {
                let query = top_level(definition)?;
                // An empty name stays so lowering still rejects it.
                let name = query.name.as_deref().filter(|name| !name.is_empty())?;
                let element = element_stream(&query.root)?;
                let only_writer = usage.writes.get(name) == Some(&1);
                if query.condition.is_some() || !only_writer {
                    return None;
                }
                let consumers = sources
                    .get(&(element, name))?
                    .iter()
                    .copied()
                    .filter(|&index| index > definition)
                    .collect::<Vec<_>>();
                let last = *consumers.last()?;
                let exact = Some(&consumers.len()) == usage.reads.get(name)
                    && consumers.iter().all(|&index| {
                        top_level(index).is_some_and(|consumer| consumer.condition.is_none())
                    })
                    && entries[definition..=last].iter().all(read_only);
                let consumptions = consumers
                    .iter()
                    .filter_map(|&index| top_level(index))
                    .map(|consumer| Consumption::of(&consumer.root))
                    .collect::<Vec<_>>();
                let count = |kind| consumptions.iter().filter(|&&read| read == kind).count();
                let cheap = consumers.len() == 1
                    || (!order_dependent(&query.root)
                        && count(Consumption::Full) <= 1
                        && count(Consumption::Page) <= 1);
                (exact && cheap).then_some(Self {
                    definition,
                    consumers,
                })
            })
            .collect()
    }

    /// Applies independent inlinings: a definition reads no variable, so it
    /// is never another inlining's consumer, and a consumer has one source,
    /// so it belongs to one inlining.
    fn apply(entries: Vec<BatchEntry>, inlinings: Vec<Self>) -> Vec<BatchEntry> {
        let definitions = inlinings
            .iter()
            .map(|inlining| inlining.definition)
            .collect::<BTreeSet<_>>();
        let mut sources = inlinings
            .into_iter()
            .flat_map(|inlining| {
                let BatchEntry::Query(query) = &entries[inlining.definition] else {
                    unreachable!("an inlined definition is a top-level query");
                };
                let root = query.root.clone();
                inlining
                    .consumers
                    .into_iter()
                    .map(move |consumer| (consumer, root.clone()))
            })
            .collect::<BTreeMap<_, _>>();
        entries
            .into_iter()
            .enumerate()
            .filter(|(index, _)| !definitions.contains(index))
            .map(|(index, mut entry)| {
                let Some(root) = sources.remove(&index) else {
                    return entry;
                };
                let BatchEntry::Query(query) = &mut entry else {
                    unreachable!("an inlining consumer is a top-level query");
                };
                *source_mut(&mut query.root) = root;
                entry
            })
            .collect()
    }
}

#[cfg(test)]
mod tests;
