//! Candidates of one gram plan in one substring split.
//!
//! A split answers in two passes. The term pass reads only the term
//! dictionary: the document frequency of each gram the plan names. From it
//! the plan is cut to what is worth reading: a gram no document holds empties
//! every conjunction it is required by, and a conjunction keeps only its
//! [`RAREST_CONJUNCTS`] rarest operands. The postings pass then runs the cut
//! plan as an unscored boolean query and collects the `entity_id` of every
//! matching document.
//!
//! Both cuts only drop conjuncts or prove a plan empty, so every document the
//! full plan matches is still collected: candidates are never lost here.

use std::collections::BTreeMap;

use helix_grep::gram;
use roaring::RoaringTreemap;
use tantivy::query::{BooleanQuery, Occur, Query, TermQuery};
use tantivy::schema::IndexRecordOption;
use tantivy::{DocSet, Searcher, Term};

use crate::error::{HelixDbError, Result};
use crate::query_resources::{bitmap, Budget};
use crate::search::substring::split::SubstringSplitFields;

/// Operands of one conjunction a split intersects; the rest only admit more
/// candidates, so they are skipped.
pub(super) const RAREST_CONJUNCTS: usize = 8;

/// Grams of one conjunction of grams looked up per split. A long literal
/// plans one gram per window; any of them is a sound conjunct, so a spread
/// subset of this many is looked up.
pub(super) const MAX_LOOKUP_GRAMS: usize = 32;

/// A gram plan with no `All` or `None` left inside: what a split reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum GramTree {
    /// Documents holding the gram.
    Gram(gram::Gram),
    /// Documents matching every operand (two or more).
    And(Vec<GramTree>),
    /// Documents matching some operand (two or more).
    Or(Vec<GramTree>),
}

/// The plan of one substring leaf.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum LeafGrams {
    /// The pattern can match nothing.
    Nothing,
    /// No gram narrows the pattern: every row is a candidate.
    Everything,
    /// Documents matching the tree.
    Tree(GramTree),
}

impl LeafGrams {
    /// The plan of a gram query, with a conjunction of more than
    /// [`MAX_LOOKUP_GRAMS`] grams cut to a spread subset of that many.
    pub(super) fn new(query: &gram::GramQuery) -> Self {
        match query {
            gram::GramQuery::None => Self::Nothing,
            gram::GramQuery::All => Self::Everything,
            query @ (gram::GramQuery::Gram(_)
            | gram::GramQuery::And(_)
            | gram::GramQuery::Or(_)) => Self::Tree(GramTree::bounded(query)),
        }
    }

    /// Documents matching every operand's plan, as one plan of one
    /// document: [`Self::Nothing`] when an operand can match nothing,
    /// [`Self::Everything`] when none narrows. Nested conjunctions flatten
    /// and repeated operands drop, so a split looks each gram up once.
    pub(super) fn and(operands: impl IntoIterator<Item = Self>) -> Self {
        operands
            .into_iter()
            .try_fold(Vec::new(), |mut trees, operand| {
                match operand {
                    Self::Nothing => return None,
                    Self::Everything => {}
                    Self::Tree(GramTree::And(nested)) => push_distinct(&mut trees, nested),
                    Self::Tree(tree @ (GramTree::Gram(_) | GramTree::Or(_))) => {
                        push_distinct(&mut trees, [tree])
                    }
                }
                Some(trees)
            })
            .map_or(Self::Nothing, |mut trees| match trees.len() {
                0 => Self::Everything,
                1 => Self::Tree(trees.pop().expect("one tree")),
                _ => Self::Tree(GramTree::And(trees)),
            })
    }

    /// Documents matching some operand's plan: [`Self::Everything`] when an
    /// operand does not narrow, [`Self::Nothing`] when every operand can
    /// match nothing. Nested disjunctions flatten and repeats drop.
    pub(super) fn or(operands: impl IntoIterator<Item = Self>) -> Self {
        operands
            .into_iter()
            .try_fold(Vec::new(), |mut trees, operand| {
                match operand {
                    Self::Everything => return None,
                    Self::Nothing => {}
                    Self::Tree(GramTree::Or(nested)) => push_distinct(&mut trees, nested),
                    Self::Tree(tree @ (GramTree::Gram(_) | GramTree::And(_))) => {
                        push_distinct(&mut trees, [tree])
                    }
                }
                Some(trees)
            })
            .map_or(Self::Everything, |mut trees| match trees.len() {
                0 => Self::Nothing,
                1 => Self::Tree(trees.pop().expect("one tree")),
                _ => Self::Tree(GramTree::Or(trees)),
            })
    }

    /// Distinct grams a split looks up.
    pub(super) fn lookups(&self) -> usize {
        match self {
            Self::Nothing | Self::Everything => 0,
            Self::Tree(tree) => tree.grams().len(),
        }
    }
}

/// Appends each of `trees` that `out` does not hold yet. Quadratic in the
/// operands of one plan, which its leaves and [`MAX_LOOKUP_GRAMS`] bound.
fn push_distinct(out: &mut Vec<GramTree>, trees: impl IntoIterator<Item = GramTree>) {
    for tree in trees {
        if !out.contains(&tree) {
            out.push(tree);
        }
    }
}

impl GramTree {
    fn bounded(query: &gram::GramQuery) -> Self {
        match query {
            gram::GramQuery::Gram(gram) => Self::Gram(*gram),
            gram::GramQuery::And(operands) => {
                let operands = operands.as_slice();
                let kept = match operands.len() {
                    len if len > MAX_LOOKUP_GRAMS
                        && operands
                            .iter()
                            .all(|operand| matches!(operand, gram::GramQuery::Gram(_))) =>
                    {
                        (0..MAX_LOOKUP_GRAMS)
                            .map(|index| &operands[index * len / MAX_LOOKUP_GRAMS])
                            .collect::<Vec<_>>()
                    }
                    _ => operands.iter().collect(),
                };
                Self::And(kept.into_iter().map(Self::bounded).collect())
            }
            gram::GramQuery::Or(operands) => {
                Self::Or(operands.as_slice().iter().map(Self::bounded).collect())
            }
            gram::GramQuery::None | gram::GramQuery::All => {
                unreachable!("a normal-form gram query holds no None or All operand")
            }
        }
    }

    /// Distinct grams, sorted.
    pub(super) fn grams(&self) -> Vec<gram::Gram> {
        let mut grams = Vec::new();
        self.visit(&mut |gram| grams.push(gram));
        grams.sort_unstable();
        grams.dedup();
        grams
    }

    fn visit(&self, out: &mut impl FnMut(gram::Gram)) {
        match self {
            Self::Gram(gram) => out(*gram),
            Self::And(operands) | Self::Or(operands) => {
                operands.iter().for_each(|operand| operand.visit(out))
            }
        }
    }

    /// Estimated matching documents, from document frequencies: a gram's
    /// own, the least operand of a conjunction, and the sum of a
    /// disjunction's operands, at most `docs`. Zero only when no document can
    /// match.
    fn estimate(&self, frequencies: &BTreeMap<gram::Gram, u64>, docs: u64) -> u64 {
        match self {
            Self::Gram(gram) => frequencies.get(gram).copied().unwrap_or(0),
            Self::And(operands) => operands
                .iter()
                .map(|operand| operand.estimate(frequencies, docs))
                .min()
                .unwrap_or(docs),
            Self::Or(operands) => operands
                .iter()
                .map(|operand| operand.estimate(frequencies, docs))
                .fold(0_u64, u64::saturating_add)
                .min(docs),
        }
    }

    /// The tree with each conjunction cut to its [`RAREST_CONJUNCTS`] rarest
    /// operands, or `None` when no document can match.
    fn cut(&self, frequencies: &BTreeMap<gram::Gram, u64>, docs: u64) -> Option<Self> {
        match self {
            Self::Gram(gram) => {
                (frequencies.get(gram).copied().unwrap_or(0) > 0).then_some(Self::Gram(*gram))
            }
            Self::And(operands) => {
                let mut ranked = operands
                    .iter()
                    .map(|operand| {
                        let cut = operand.cut(frequencies, docs)?;
                        Some((operand.estimate(frequencies, docs), cut))
                    })
                    .collect::<Option<Vec<_>>>()?;
                ranked.sort_by_key(|(estimate, _)| *estimate);
                ranked.truncate(RAREST_CONJUNCTS);
                let mut operands = ranked.into_iter().map(|(_, cut)| cut).collect::<Vec<_>>();
                Some(match operands.len() {
                    1 => operands.pop().expect("one operand"),
                    _ => Self::And(operands),
                })
            }
            Self::Or(operands) => {
                let mut operands = operands
                    .iter()
                    .filter_map(|operand| operand.cut(frequencies, docs))
                    .collect::<Vec<_>>();
                match operands.len() {
                    0 => None,
                    1 => operands.pop(),
                    _ => Some(Self::Or(operands)),
                }
            }
        }
    }

    fn query(&self, fields: SubstringSplitFields) -> Box<dyn Query> {
        match self {
            Self::Gram(gram) => Box::new(TermQuery::new(
                term(fields, *gram),
                IndexRecordOption::Basic,
            )),
            Self::And(operands) => Box::new(BooleanQuery::new(
                operands
                    .iter()
                    .map(|operand| (Occur::Must, operand.query(fields)))
                    .collect(),
            )),
            Self::Or(operands) => Box::new(BooleanQuery::new(
                operands
                    .iter()
                    .map(|operand| (Occur::Should, operand.query(fields)))
                    .collect(),
            )),
        }
    }
}

fn term(fields: SubstringSplitFields, gram: gram::Gram) -> Term {
    let field = match gram.field() {
        gram::GramField::Exact => fields.gram_exact,
        gram::GramField::Folded => fields.gram_folded,
    };
    Term::from_field_u64(field, gram.code())
}

/// What one split's term pass found for one plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SplitTerms {
    /// Live documents of the split.
    pub(super) docs: u64,
    /// Estimated matching documents.
    pub(super) estimate: u64,
    /// The plan to read postings for, or `None` when nothing can match.
    pub(super) cut: Option<GramTree>,
}

/// The term pass of `tree` over one split.
pub(super) fn term_pass(
    searcher: &Searcher,
    fields: SubstringSplitFields,
    tree: &GramTree,
) -> Result<SplitTerms> {
    let docs = searcher.num_docs();
    let frequencies = tree
        .grams()
        .into_iter()
        .map(|gram| {
            searcher
                .doc_freq(&term(fields, gram))
                .map(|frequency| (gram, frequency))
                .map_err(|error| split_error("read a substring gram's frequency", error))
        })
        .collect::<Result<BTreeMap<_, _>>>()?;
    Ok(SplitTerms {
        docs,
        estimate: tree.estimate(&frequencies, docs),
        cut: tree.cut(&frequencies, docs),
    })
}

/// Matching documents read between two cancellation checks.
const POSTINGS_CHECK_DOCS: usize = 4096;

/// The in-`scope` entities of the documents `cut` matches in one split,
/// admitted under `budget` as they are collected.
///
/// The documents are walked here rather than by a Tantivy collector so the
/// walk stops between bounded steps: once `check` fails (the request's
/// deadline passed or nobody awaits the result), or once the candidates
/// outgrow the request's memory budget.
pub(super) fn postings_pass(
    searcher: &Searcher,
    fields: SubstringSplitFields,
    cut: &GramTree,
    scope: &RoaringTreemap,
    budget: Option<&Budget>,
    check: impl Fn() -> Result<()>,
) -> Result<bitmap::Bitmap> {
    let weight = cut
        .query(fields)
        .weight(tantivy::query::EnableScoring::disabled_from_searcher(
            searcher,
        ))
        .map_err(|error| split_error("plan substring candidates", error))?;
    let mut entities = bitmap::Builder::new(budget)?;
    let mut missing = 0_u64;
    let mut buffer = [0; tantivy::COLLECT_BLOCK_BUFFER_LEN];
    for reader in searcher.segment_readers() {
        let ids = reader
            .fast_fields()
            .u64(crate::search::substring::split::ENTITY_ID_FIELD)
            .map_err(|error| split_error("open substring entity ids", error))?;
        let alive = reader.alive_bitset();
        let mut docs = weight
            .scorer(reader, 1.0)
            .map_err(|error| split_error("collect substring candidates", error))?;
        let mut unchecked = 0;
        loop {
            if unchecked >= POSTINGS_CHECK_DOCS {
                check()?;
                unchecked = 0;
            }
            let filled = docs.fill_buffer(&mut buffer);
            for &doc in &buffer[..filled] {
                if alive.is_some_and(|alive| alive.is_deleted(doc)) {
                    continue;
                }
                let Some(entity) = ids.first(doc) else {
                    missing += 1;
                    continue;
                };
                if scope.contains(entity) {
                    entities.insert(entity)?;
                }
            }
            if filled < buffer.len() {
                break;
            }
            unchecked += filled;
        }
    }
    if missing > 0 {
        return Err(HelixDbError::IndexCatalogCorruption(format!(
            "{missing} substring split documents have no entity_id"
        )));
    }
    Ok(entities.finish())
}

fn split_error(action: &str, error: tantivy::TantivyError) -> HelixDbError {
    HelixDbError::IndexCatalogCorruption(format!("failed to {action}: {error}"))
}
