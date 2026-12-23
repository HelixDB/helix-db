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
//!   variable returned, path history included, and reads the source in
//!   full at most once, as materializing it does; see [`Inlinings`].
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
use helix_ast::expr;
use helix_ast::graph::{EdgeRef, NodeRef};
use helix_ast::traversal::AstNode;

use crate::{analysis, context, error};

/// Rewrites `entries` so unread captures and inlinable variables stream.
///
/// Returns the entries unchanged, without copying them, when neither
/// rewrite applies, which is the common case. The work is linear in the
/// size of the batch, and `control` is polled once per entry of each pass,
/// so a caller can stop it with [`error::PlannerError::PlanningStopped`].
/// `limits` are the limits the entries are planned under, which decide
/// which label scans read only whole labels.
pub(super) fn streaming_entries<'a>(
    entries: &'a [BatchEntry],
    returns: &[String],
    limits: &context::PlannerLimits,
    control: &dyn context::PlanningControl,
) -> Result<Cow<'a, [BatchEntry]>, error::PlannerError> {
    let keep_planning = || match control.should_stop() {
        true => Err(error::PlannerError::PlanningStopped),
        false => Ok(()),
    };
    keep_planning()?;
    let unread = Usage::of(entries, returns).unread_captures();
    let entries = match unread.is_empty() {
        true => Cow::Borrowed(entries),
        false => Cow::Owned(
            entries
                .iter()
                .map(|entry| {
                    keep_planning()?;
                    let mut entry = entry.clone();
                    without_captures(&mut entry, &unread);
                    Ok(entry)
                })
                .collect::<Result<Vec<_>, error::PlannerError>>()?,
        ),
    };
    // Removing a capture only removes a write, so the usage of the rewritten
    // entries holds every read the inlining rules need.
    let inlinings = Inlinings::find(
        &entries,
        &Usage::of(&entries, returns),
        limits,
        &keep_planning,
    )?;
    if inlinings.definitions.is_empty() {
        return Ok(entries);
    }
    inlinings
        .apply(entries.into_owned(), &keep_planning)
        .map(Cow::Owned)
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
            | AstNode::HybridSearchNodes { .. }
            | AstNode::HybridSearchEdges { .. }
            | AstNode::CreateIndex { .. }
            | AstNode::DropIndex { .. }
            | AstNode::GetIndexBuild { .. }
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
            | AstNode::HybridSearchNodesWithin { input, .. }
            | AstNode::HybridSearchEdgesWithin { input, .. }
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
    /// Names some step reads other than as an `n(var)`/`e(var)` source.
    /// `select` and `inject` hand on the stored rows, path history and all,
    /// so these names may be read with their history.
    history_reads: BTreeSet<&'a str>,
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
        reads.into_iter().flatten().for_each(|read| {
            *self.reads.entry(read.name()).or_default() += 1;
            match read {
                Read::Other(name) => {
                    self.history_reads.insert(name);
                }
                Read::Source(..) => {}
            }
        });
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
    std::iter::successors(Some(node), |node| step(node).0)
        .last()
        .unwrap_or(node)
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

/// The most levels an entry may nest once its inlined source is spliced in,
/// in the unit [`helix_ast::query::QueryRequest::check_nesting`] bounds: the
/// entry, and each step, predicate, expression and value below it.
///
/// Splicing puts the whole definition, its predicates and expressions
/// included, below the consumer's source, so a consumer is inlined into
/// only while the two together stay within the bound every request is
/// checked against. Inlining therefore never builds an entry deeper than
/// one a client could send, however long a chain of variables is or however
/// deep its filters nest, and every recursive walk of a planned entry stays
/// within the depth it was sized for.
const MAX_INLINED_DEPTH: usize = helix_ast::query::MAX_REQUEST_JSON_DEPTH;

/// JSON levels above an entry's root in a request body: the body, its
/// `query`, the `read` or `write` batch, its `entries`, the entry and its
/// `query`.
const ENTRY_ROOT_JSON_DEPTH: usize = 6;

/// The most steps an entry's input chain may have once its inlined source
/// is spliced in: the most a JSON request can send.
///
/// Each step nests its input two JSON levels deeper (the variant tag and its
/// fields), so no entry of a request within
/// [`helix_ast::query::MAX_REQUEST_JSON_DEPTH`] has more. [`MAX_INLINED_DEPTH`]
/// alone would let a spliced chain have about twice as many, since a step
/// is only one of its levels; recursive walks over steps (planning,
/// lowering, execution) take the deepest frames, so inlining never builds a
/// longer chain than a client could send.
const MAX_INLINED_STEPS: usize =
    (helix_ast::query::MAX_REQUEST_JSON_DEPTH - ENTRY_ROOT_JSON_DEPTH) / 2;

/// The most bytes of definitions, as compact JSON, inlining may copy across
/// a batch.
///
/// Every consumer but the last plans its own copy of the definition, so one
/// large definition (a long label list, say) read by many probes would
/// otherwise be copied and planned once per probe. Past the cap a variable
/// stays materialized, so the copies planning a batch makes never come to
/// more than this much JSON, however many probes a request carries.
const MAX_COPIED_BYTES: usize = 1 << 20;

/// A plain element stream: a non-variable source, or the source an earlier
/// inlining spliced in, followed only by filters, expansions, dedup, windows
/// and orderings.
///
/// Such a stream carries no row annotations (`$distance`, `$score`,
/// `$rrf_score`, bindings, sacks) and reads no variable, so `n(var)` over its result
/// yields exactly its rows: the same elements, in the same order, with the
/// same repeats. Only the row path differs: `n(var)` starts each row's path
/// afresh while the inlined traversal keeps its history, which only a
/// [`history_blind`] consumer whose own name is never read with its history
/// is sure not to see. Searches, bindings, captures, variable reads,
/// mutations, branches and terminals are not plain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Stream {
    element: Element,
    /// Whether its rows depend on the order its plan yields them in: a
    /// window, or a sort whose ties the plan breaks.
    ordered: bool,
    /// Whether every element its plan reads is one of its rows: an
    /// unfiltered scan of every element, or of whole labels that `limits`
    /// let the planner read as label bitmaps. A probe or a page of a dense
    /// stream reads only rows it returns; of any other stream (a filter, an
    /// expansion, IDs that may be missing, more labels than an index union
    /// may read, which is planned as a filtered full scan) it may read the
    /// whole source looking for them.
    dense: bool,
}

impl Stream {
    /// The stream `root` yields, with `inlined` the stream spliced in for
    /// its `n(var)`/`e(var)` source, if one is.
    fn of(root: &AstNode, inlined: Option<Self>, limits: &context::PlannerLimits) -> Option<Self> {
        let chain = std::iter::successors(Some(root), |node| step(node).0).collect::<Vec<_>>();
        let (source, steps) = chain.split_last()?;
        let scan = |element, dense| Self {
            element,
            ordered: false,
            dense,
        };
        // Mirrors the label-domain access rule, which reads at most
        // `max_index_union_branches` labels as bitmaps.
        let labels_only = |predicate| match analysis::conjunctive_label_domain(predicate) {
            Some((
                analysis::FiniteLabelDomain::Empty | analysis::FiniteLabelDomain::One(_),
                None,
            )) => true,
            Some((analysis::FiniteLabelDomain::Many(labels), None)) => matches!(
                limits.max_index_union_branches,
                context::IndexUnionBranchLimit::Limited(limit) if labels.len() <= limit.get()
            ),
            Some((_, Some(_))) | None => false,
        };
        let start = match source {
            AstNode::Nodes {
                reference: NodeRef::All,
            } => scan(Element::Node, true),
            AstNode::Edges {
                reference: EdgeRef::All,
            } => scan(Element::Edge, true),
            AstNode::Nodes {
                reference: NodeRef::Ids(_) | NodeRef::Param(_),
            } => scan(Element::Node, false),
            AstNode::Edges {
                reference: EdgeRef::Ids(_) | EdgeRef::Param(_),
            } => scan(Element::Edge, false),
            AstNode::NodesWhere { predicate } => scan(Element::Node, labels_only(predicate)),
            AstNode::EdgesWhere { predicate } => scan(Element::Edge, labels_only(predicate)),
            AstNode::Nodes {
                reference: NodeRef::Var(_),
            }
            | AstNode::Edges {
                reference: EdgeRef::Var(_),
            } => inlined?,
            _ => return None,
        };
        steps.iter().rev().try_fold(start, |stream, node| {
            let element = match (node, stream.element) {
                (
                    AstNode::Out { .. } | AstNode::In { .. } | AstNode::Both { .. },
                    Element::Node,
                ) => Element::Node,
                (
                    AstNode::OutE { .. } | AstNode::InE { .. } | AstNode::BothE { .. },
                    Element::Node,
                ) => Element::Edge,
                (
                    AstNode::OutN { .. } | AstNode::InN { .. } | AstNode::OtherN { .. },
                    Element::Edge,
                ) => Element::Node,
                (
                    AstNode::Has { .. }
                    | AstNode::HasLabel { .. }
                    | AstNode::HasKey { .. }
                    | AstNode::Where { .. }
                    | AstNode::Dedup { .. }
                    | AstNode::EdgeHas { .. }
                    | AstNode::EdgeHasLabel { .. }
                    | AstNode::Limit { .. }
                    | AstNode::Skip { .. }
                    | AstNode::Range { .. }
                    | AstNode::OrderBy { .. }
                    | AstNode::OrderByMultiple { .. },
                    element,
                ) => element,
                _ => return None,
            };
            let windowed_or_sorted = matches!(
                node,
                AstNode::Limit { .. }
                    | AstNode::Skip { .. }
                    | AstNode::Range { .. }
                    | AstNode::OrderBy { .. }
                    | AstNode::OrderByMultiple { .. }
            );
            Some(Self {
                element,
                ordered: stream.ordered || windowed_or_sorted,
                dense: false,
            })
        })
    }
}

/// The element of the rows `node` yields from rows holding `element`, when
/// it never reads its input row's history: the path, and what earlier
/// steps attached to the row.
///
/// `n(var)`/`e(var)` rebuild each row from its ID with a fresh path, while
/// an inlined traversal keeps the path of every step before it, so only a
/// consumer made of these steps returns the same rows either way. `path`,
/// `simple_path`, `other_n` and `both` on an edge (which pick the endpoint
/// the path did not arrive from), labels, sacks, branch bodies and every
/// step not listed here may see the difference; a new step is not inlined
/// into until it is listed.
const fn history_blind(node: &AstNode, element: Element) -> Option<Element> {
    match (node, element) {
        (AstNode::Both { .. }, Element::Edge) => None,
        (
            AstNode::Out { .. }
            | AstNode::In { .. }
            | AstNode::Both { .. }
            | AstNode::OutN { .. }
            | AstNode::InN { .. },
            _,
        ) => Some(Element::Node),
        (AstNode::OutE { .. } | AstNode::InE { .. } | AstNode::BothE { .. }, _) => {
            Some(Element::Edge)
        }
        (
            AstNode::Has { .. }
            | AstNode::HasLabel { .. }
            | AstNode::HasKey { .. }
            | AstNode::Where { .. }
            | AstNode::Dedup { .. }
            | AstNode::EdgeHas { .. }
            | AstNode::EdgeHasLabel { .. }
            | AstNode::Limit { .. }
            | AstNode::Skip { .. }
            | AstNode::Range { .. }
            | AstNode::OrderBy { .. }
            | AstNode::OrderByMultiple { .. }
            | AstNode::Count { .. }
            | AstNode::Exists { .. }
            | AstNode::Id { .. }
            | AstNode::Label { .. }
            | AstNode::Values { .. }
            | AstNode::ValueMap { .. }
            | AstNode::EdgeProperties { .. },
            element,
        ) => Some(element),
        _ => None,
    }
}

/// The size of an inlined definition once its own inlined source is spliced
/// in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Measure {
    /// Bytes of compact JSON.
    bytes: usize,
    /// Levels it nests, itself the first; see [`AstNode::nesting_depth`].
    depth: usize,
    /// Steps in its input chain, its source included.
    steps: usize,
}

/// The most rows a [`Consumption::Page`] may end at.
///
/// A page of a dense source reads only the rows up to its end, so inlining
/// it next to a consumer that reads the whole source reads at most this many
/// rows on top of the one full read materializing makes. A longer window, or
/// one whose end is only known at run time, may read about as much as the
/// whole source, so it counts as a full read.
const MAX_PAGE_ROWS: usize = 1_000;

/// How a consumer reads the source it would inline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Consumption {
    /// Stops at the first row (`exists`), in whatever order rows come.
    Probe,
    /// Stops after a window (`limit`, `range`) that ends within
    /// [`MAX_PAGE_ROWS`] rows, and whose rows depend on the order the source
    /// yields them in.
    Page,
    /// A window whose rows depend on the order the source yields them in,
    /// like a page, but which may read every row, like a full read: it ends
    /// past [`MAX_PAGE_ROWS`] or at a bound only known at run time.
    Window,
    /// May read every row: a count, a sort, a filter or an unbounded stream.
    Full,
}

impl Consumption {
    /// Classifies `root` by the first step above its source that is not a
    /// `dedup`. A filter, sort or expansion below a window can make the
    /// window read the whole source, so the window must come first.
    fn of(root: &AstNode) -> Self {
        let page = |end: &expr::StreamBound| match end {
            expr::StreamBound::Literal(end) if *end <= MAX_PAGE_ROWS => Self::Page,
            expr::StreamBound::Literal(_) | expr::StreamBound::Expr(_) => Self::Window,
        };
        let chain = std::iter::successors(Some(root), |node| step(node).0).collect::<Vec<_>>();
        chain
            .iter()
            .rev()
            .skip(1)
            .find(|node| !matches!(node, AstNode::Dedup { .. }))
            .map_or(Self::Full, |node| match node {
                AstNode::Exists { .. } => Self::Probe,
                AstNode::Limit { count: end, .. } | AstNode::Range { end, .. } => page(end),
                _ => Self::Full,
            })
    }

    /// Whether it may read the whole source, whatever the source.
    const fn reads_all(self) -> bool {
        matches!(self, Self::Window | Self::Full)
    }

    /// Whether its rows depend on the order the source yields them in.
    const fn windowed(self) -> bool {
        matches!(self, Self::Page | Self::Window)
    }
}

/// The variables to inline, found in one pass over the batch in entry
/// order, so a chain of variables resolves in linear time.
///
/// A named entry is replaced by its traversal at each of its consumers, the
/// `n(var)`/`e(var)` sources of later entries, only when that returns
/// exactly what the consumers returned:
///
/// - the entry is top level, unconditional and not returned, its name is
///   non-empty and written nowhere else, and its traversal, with its own
///   inlined source spliced in, is a plain [`Stream`];
/// - every read of the name is the source of a later, unconditional
///   top-level entry of the same element kind whose steps above that source
///   are all [`history_blind`] for the rows they see;
/// - every entry from the definition to the last consumer is read-only, so
///   each consumer sees the graph the definition saw;
/// - no entry depends on whether the entry before it returned rows;
/// - no consumer's own name is read with its history: by `select`,
///   `inject` or any read but an `n(var)`/`e(var)` source. A consumer's rows
///   keep the path of the definition spliced below it, which those reads
///   hand on unchanged; and
/// - several consumers agree on rows: the definition has no window or sort
///   and at most one consumer is a window ([`Consumption::Page`] or
///   [`Consumption::Window`]). Each consumer plans its copy on its own, so
///   two windows could each see the rows in a different order and overlap
///   or miss rows.
///
/// It also never reads the source in full more than once, as materializing
/// it does: at most one consumer may read the whole source. That is a
/// [`Consumption::Full`] or [`Consumption::Window`] consumer, or any consumer
/// of a stream that is not [`Stream::dense`]; a probe or a page of a dense
/// stream reads at most [`MAX_PAGE_ROWS`] rows. Every consumer stays within
/// [`MAX_INLINED_DEPTH`] and [`MAX_INLINED_STEPS`] once spliced, and the
/// copies of all definitions together within [`MAX_COPIED_BYTES`].
#[derive(Debug, Default)]
struct Inlinings {
    /// The last consumer of each inlined definition, by definition.
    definitions: BTreeMap<usize, usize>,
    /// The definition spliced into each consumer's source, by consumer.
    sources: BTreeMap<usize, usize>,
}

impl Inlinings {
    fn find(
        entries: &[BatchEntry],
        usage: &Usage<'_>,
        limits: &context::PlannerLimits,
        keep_planning: &dyn Fn() -> Result<(), error::PlannerError>,
    ) -> Result<Self, error::PlannerError> {
        let mut found = Self::default();
        if usage.reads_previous_entry {
            return Ok(found);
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
        // `writers[i]` counts the entries before `i` that may write, so a
        // range of entries is checked read-only in constant time.
        let writers = std::iter::once(0)
            .chain(entries.iter().scan(0, |writers, entry| {
                *writers += usize::from(!read_only(entry));
                Some(*writers)
            }))
            .collect::<Vec<_>>();
        // Every top-level entry whose source is a variable, by that variable,
        // in index order, so each definition looks its consumers up.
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
        // The stream of each entry once its own inlined source is spliced
        // in. A definition comes before its consumers, so its stream is known
        // when they are reached.
        let mut streams = Vec::<Option<Stream>>::with_capacity(entries.len());
        // The JSON size and nesting depth of each inlined definition once its
        // own inlined source is spliced in, and the bytes the copies take so
        // far.
        let mut measures = BTreeMap::<usize, Measure>::new();
        let mut copied = 0_usize;
        for definition in 0..entries.len() {
            keep_planning()?;
            let inlined = found
                .sources
                .get(&definition)
                .and_then(|&source| streams[source]);
            let stream =
                top_level(definition).and_then(|query| Stream::of(&query.root, inlined, limits));
            streams.push(stream);
            let inlining = (|| {
                let stream = stream?;
                let query = top_level(definition)?;
                // An empty name stays so lowering still rejects it.
                let name = query.name.as_deref().filter(|name| !name.is_empty())?;
                if query.condition.is_some() || usage.writes.get(name) != Some(&1) {
                    return None;
                }
                let consumers = sources.get(&(stream.element, name))?;
                let consumers =
                    &consumers[consumers.partition_point(|&index| index <= definition)..];
                let &last = consumers.last()?;
                let inner = found
                    .sources
                    .get(&definition)
                    .map(|source| measures[source]);
                // The spliced source sits at the bottom of the definition's
                // input chain, in place of its own source, so its levels and
                // steps start there. Each entry is walked once, and the
                // measure of a spliced source is reused.
                let chain = std::iter::successors(Some(&query.root), |node| step(node).0).count();
                let steps = inner.map_or(chain, |inner| chain - 1 + inner.steps);
                let depth = query
                    .root
                    .nesting_depth()
                    .max(inner.map_or(0, |inner| chain - 1 + inner.depth));
                // A consumer's own rows keep the spliced definition's path,
                // so a consumer whose name is read with its history keeps the
                // definition materialized. `n(var)`/`e(var)` reads of it
                // start afresh, so a chain of variables still inlines.
                let roots = consumers
                    .iter()
                    .map(|&index| {
                        top_level(index)
                            .filter(|consumer| {
                                consumer.condition.is_none()
                                    && consumer
                                        .name
                                        .as_deref()
                                        .is_none_or(|name| !usage.history_reads.contains(name))
                            })
                            .map(|consumer| &consumer.root)
                    })
                    .collect::<Option<Vec<_>>>()?;
                let exact = Some(&consumers.len()) == usage.reads.get(name)
                    && writers[last + 1] == writers[definition]
                    && roots.iter().all(|root| {
                        let above = std::iter::successors(Some(*root), |node| step(node).0)
                            .take_while(|node| step(node).0.is_some())
                            .collect::<Vec<_>>();
                        above
                            .iter()
                            .rev()
                            .try_fold(stream.element, |element, node| history_blind(node, element))
                            .is_some()
                            // The entry, the steps above its source, then the
                            // definition in the source's place.
                            && 1 + above.len() + depth <= MAX_INLINED_DEPTH
                            && above.len() + steps <= MAX_INLINED_STEPS
                    });
                let consumptions = roots
                    .iter()
                    .map(|root| Consumption::of(root))
                    .collect::<Vec<_>>();
                let whole_reads = consumptions
                    .iter()
                    .filter(|read| read.reads_all() || !stream.dense)
                    .count();
                let windows = consumptions.iter().filter(|read| read.windowed()).count();
                let agree = consumers.len() == 1 || (!stream.ordered && windows <= 1);
                if !(exact && agree && whole_reads <= 1) {
                    return None;
                }
                // Measured only for definitions that pass every other rule,
                // so each entry is serialized at most once.
                let bytes = serde_json::to_vec(&query.root)
                    .map_or(usize::MAX, |json| json.len())
                    .saturating_add(inner.map_or(0, |inner| inner.bytes));
                let copies = (consumers.len() - 1).saturating_mul(bytes);
                (copied.saturating_add(copies) <= MAX_COPIED_BYTES).then_some((
                    last,
                    consumers,
                    Measure {
                        bytes,
                        depth,
                        steps,
                    },
                    copies,
                ))
            })();
            let Some((last, consumers, measure, copies)) = inlining else {
                continue;
            };
            measures.insert(definition, measure);
            copied += copies;
            found.definitions.insert(definition, last);
            found
                .sources
                .extend(consumers.iter().map(|&consumer| (consumer, definition)));
        }
        Ok(found)
    }

    /// Splices each inlined definition into its consumers' sources and drops
    /// it, in one pass: a definition comes before its consumers, so its own
    /// source is already spliced when they copy it, and its last consumer
    /// moves it instead of copying.
    fn apply(
        self,
        entries: Vec<BatchEntry>,
        keep_planning: &dyn Fn() -> Result<(), error::PlannerError>,
    ) -> Result<Vec<BatchEntry>, error::PlannerError> {
        let mut resolved = BTreeMap::<usize, AstNode>::new();
        let mut kept = Vec::with_capacity(entries.len() - self.definitions.len());
        for (index, mut entry) in entries.into_iter().enumerate() {
            keep_planning()?;
            let BatchEntry::Query(query) = &mut entry else {
                kept.push(entry);
                continue;
            };
            if let Some(&definition) = self.sources.get(&index) {
                let inlined = match self.definitions[&definition] == index {
                    true => resolved.remove(&definition),
                    false => resolved.get(&definition).cloned(),
                };
                let Some(inlined) = inlined else {
                    unreachable!("a definition is resolved before its consumers");
                };
                *source_mut(&mut query.root) = inlined;
            }
            match self.definitions.contains_key(&index) {
                true => {
                    resolved.insert(index, std::mem::replace(&mut query.root, AstNode::Context));
                }
                false => kept.push(entry),
            }
        }
        debug_assert!(
            resolved.is_empty(),
            "every definition reaches its last consumer"
        );
        Ok(kept)
    }
}

#[cfg(test)]
mod tests;
