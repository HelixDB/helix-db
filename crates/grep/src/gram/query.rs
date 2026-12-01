//! The boolean gram query, its normal form, and the plan of a literal.

use std::collections::BTreeSet;
use std::fmt;

use regex_syntax::hir;

use super::{simplify, Gram, GramField};

/// A monotone boolean query over grams, in normal form.
///
/// Only this module's normalising constructors build `And` and `Or`, so every
/// query holds these invariants:
///
/// - `And` and `Or` hold two or more distinct operands, sorted;
/// - no operand is `None` or `All`, no `And` holds an `And`, and no `Or` holds
///   an `Or`;
/// - no `And` holds an `Or` that one of its gram operands already satisfies,
///   and no `Or` holds a branch whose operands include another branch's.
///
/// The query has no negation, so dropping an `And` operand or widening to
/// `All` only admits more documents.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum GramQuery {
    /// No document matches: the pattern can match nothing.
    None,
    /// Every document is a candidate: the pattern has no usable grams.
    All,
    /// Documents indexed under this gram.
    Gram(Gram),
    /// Documents that satisfy every operand.
    And(Operands),
    /// Documents that satisfy at least one operand.
    Or(Operands),
}

/// The two or more distinct, sorted operands of an `And` or `Or`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Operands(Vec<GramQuery>);

impl Operands {
    /// The operands, sorted.
    pub fn as_slice(&self) -> &[GramQuery] {
        &self.0
    }

    /// The operands, sorted.
    pub fn into_vec(self) -> Vec<GramQuery> {
        self.0
    }
}

impl GramQuery {
    /// The plan for a literal substring, matched case-sensitively or under
    /// `(?i)` (Unicode simple case folding).
    ///
    /// Contract: every text that contains `text` (under `(?i)` when
    /// `case_insensitive`, as [`crate::Matcher`] compiled from
    /// `Pattern { kind: Literal, text, case_insensitive }` matches it)
    /// satisfies the plan, evaluated on that text's [`super::index_grams`].
    /// A literal shorter than three scalars plans to `All`. Only the first
    /// [`super::MAX_LITERAL_SCALARS`] scalars are planned, so the plan of a
    /// longer literal is the plan of that prefix, whatever its length.
    ///
    /// - Case-sensitive: the `And` of every distinct exact gram of the
    ///   planned prefix, so the executor can pick the rarest per split. Each
    ///   exact gram implies its folded gram (rule R-a), so no folded gram is
    ///   needed.
    /// - `(?i)`: each scalar expands to the class regex-syntax matches it with
    ///   (the same `case_fold_simple` its translator applies to a `(?i)`
    ///   literal). Each window is the `Or` of its exact preimages and of their
    ///   folded grams. Rule R-b keeps the one folded gram when every preimage
    ///   folds to it, so a window with a cased scalar also folds its digits
    ///   (`brca1` reads `CA0`). R-a keeps the exact gram of a window without
    ///   cased scalars. If regex-syntax and [`super::fold_v1()`] ever disagree on
    ///   a case pair, the preimages fold to several grams and the window keeps
    ///   an `Or` over all of them instead of losing a preimage.
    ///
    /// ```
    /// use helix_grep::gram::{self, GramQuery};
    ///
    /// assert_eq!(
    ///     GramQuery::literal("BRCA1", false).to_string(),
    ///     r#"AND("BRC", "CA1", "RCA")"#
    /// );
    /// assert_eq!(
    ///     GramQuery::literal("brca1", true).to_string(),
    ///     r#"AND(f"BRC", f"CA0", f"RCA")"#
    /// );
    /// assert_eq!(
    ///     GramQuery::literal("nct-123", true).to_string(),
    ///     r#"AND("-12", "123", f"CT-", f"NCT", f"T-0")"#
    /// );
    /// assert_eq!(GramQuery::literal("ab", false), GramQuery::All);
    ///
    /// let long = "abc".repeat(gram::MAX_LITERAL_SCALARS);
    /// let prefix = &long[..gram::MAX_LITERAL_SCALARS];
    /// assert_eq!(GramQuery::literal(&long, true), GramQuery::literal(prefix, true));
    /// ```
    pub fn literal(text: &str, case_insensitive: bool) -> Self {
        let text = match text.char_indices().nth(super::MAX_LITERAL_SCALARS) {
            Some((end, _)) => &text[..end],
            None => text,
        };
        if !case_insensitive {
            // Already final: `simplify` and `cap` keep every exact gram, and
            // skipping them keeps a long literal linear in its length.
            return and(super::index_grams(text).exact.into_iter().map(|code| {
                Self::Gram(Gram {
                    field: GramField::Exact,
                    code,
                })
            }));
        }
        let classes = text
            .chars()
            .map(|c| {
                let mut class = hir::ClassUnicode::new([hir::ClassUnicodeRange::new(c, c)]);
                class.case_fold_simple();
                class
                    .iter()
                    .flat_map(|range| range.start()..=range.end())
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        let windows = classes
            .iter()
            .zip(classes.iter().skip(1))
            .zip(classes.iter().skip(2));
        let query = and(windows.flat_map(|((first, second), third)| {
            let preimages = first
                .iter()
                .flat_map(|&a| {
                    second
                        .iter()
                        .flat_map(move |&b| third.iter().map(move |&c| [a, b, c]))
                })
                .collect::<Vec<_>>();
            [
                or(preimages
                    .iter()
                    .map(|&chars| Self::Gram(Gram::exact(chars)))),
                or(preimages
                    .iter()
                    .map(|&chars| Self::Gram(Gram::folded(chars)))),
            ]
        }));
        simplify::cap(simplify::simplify(query), super::MAX_LEAVES)
    }

    /// Whether a document with these grams satisfies the query.
    ///
    /// ```
    /// use helix_grep::gram::{self, GramQuery};
    ///
    /// let document = gram::index_grams("hazard ratio 0.7");
    /// assert!(GramQuery::literal("HAZARD", true).eval(&document));
    /// assert!(!GramQuery::literal("HAZARD", false).eval(&document));
    /// assert!(GramQuery::All.eval(&document));
    /// assert!(!GramQuery::None.eval(&document));
    /// ```
    pub fn eval(&self, document: &super::DocumentGrams) -> bool {
        match self {
            Self::None => false,
            Self::All => true,
            Self::Gram(gram) => document.contains(*gram),
            Self::And(operands) => operands.0.iter().all(|operand| operand.eval(document)),
            Self::Or(branches) => branches.0.iter().any(|branch| branch.eval(document)),
        }
    }

    /// Gram leaves, counting repeats.
    ///
    /// ```
    /// use helix_grep::gram::GramQuery;
    ///
    /// assert_eq!(GramQuery::literal("abcdef", false).leaves(), 4);
    /// assert_eq!(GramQuery::All.leaves(), 0);
    /// ```
    pub fn leaves(&self) -> usize {
        match self {
            Self::None | Self::All => 0,
            Self::Gram(_) => 1,
            Self::And(operands) | Self::Or(operands) => {
                operands.0.iter().map(GramQuery::leaves).sum()
            }
        }
    }

    /// The distinct grams the query reads.
    ///
    /// ```
    /// use helix_grep::gram::{Gram, GramQuery};
    ///
    /// let grams = GramQuery::literal("abab", false).grams();
    /// assert_eq!(
    ///     grams.into_iter().collect::<Vec<_>>(),
    ///     [Gram::exact(['a', 'b', 'a']), Gram::exact(['b', 'a', 'b'])]
    /// );
    /// ```
    pub fn grams(&self) -> BTreeSet<Gram> {
        match self {
            Self::None | Self::All => BTreeSet::new(),
            Self::Gram(gram) => BTreeSet::from([*gram]),
            Self::And(operands) | Self::Or(operands) => {
                operands.0.iter().flat_map(GramQuery::grams).collect()
            }
        }
    }
}

impl fmt::Display for GramQuery {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (name, operands) = match self {
            Self::None => return formatter.write_str("NONE"),
            Self::All => return formatter.write_str("ALL"),
            Self::Gram(gram) => return write!(formatter, "{gram}"),
            Self::And(operands) => ("AND", operands),
            Self::Or(operands) => ("OR", operands),
        };
        write!(formatter, "{name}(")?;
        for (index, operand) in operands.0.iter().enumerate() {
            if index > 0 {
                formatter.write_str(", ")?;
            }
            write!(formatter, "{operand}")?;
        }
        formatter.write_str(")")
    }
}

/// The operands an `And` operand contributes: its own for an `And`, itself
/// otherwise. Sorted, because `And` operands are.
fn conjuncts(query: &GramQuery) -> &[GramQuery] {
    match query {
        GramQuery::And(operands) => &operands.0,
        GramQuery::None | GramQuery::All | GramQuery::Gram(_) | GramQuery::Or(_) => {
            std::slice::from_ref(query)
        }
    }
}

/// One operand is the query itself; none is `empty`.
fn collapse(
    operands: Vec<GramQuery>,
    empty: GramQuery,
    wrap: fn(Operands) -> GramQuery,
) -> GramQuery {
    match <[GramQuery; 1]>::try_from(operands) {
        Ok([only]) => only,
        Err(operands) if operands.is_empty() => empty,
        Err(operands) => wrap(Operands(operands)),
    }
}

/// Normalising `And`: flattens, drops `All`, is `None` if any operand is,
/// sorts, deduplicates and absorbs `a AND (a OR b) = a`. Exact.
pub(crate) fn and(items: impl IntoIterator<Item = GramQuery>) -> GramQuery {
    let flattened = items
        .into_iter()
        .try_fold(Vec::new(), |mut operands, item| {
            match item {
                GramQuery::None => return None,
                GramQuery::All => {}
                GramQuery::And(nested) => operands.extend(nested.0),
                GramQuery::Gram(_) | GramQuery::Or(_) => operands.push(item),
            }
            Some(operands)
        });
    let Some(mut operands) = flattened else {
        return GramQuery::None;
    };
    operands.sort();
    operands.dedup();
    if !operands
        .iter()
        .any(|operand| matches!(operand, GramQuery::Or(_)))
    {
        // Nothing to absorb, and a long literal stays linear to normalise.
        return collapse(operands, GramQuery::All, GramQuery::And);
    }
    let grams = operands
        .iter()
        .filter(|operand| matches!(operand, GramQuery::Gram(_)))
        .cloned()
        .collect::<BTreeSet<_>>();
    operands.retain(|operand| {
        let GramQuery::Or(branches) = operand else {
            return true;
        };
        !branches
            .0
            .iter()
            .any(|branch| conjuncts(branch).iter().all(|c| grams.contains(c)))
    });
    collapse(operands, GramQuery::All, GramQuery::And)
}

/// Normalising `Or`: flattens, drops `None`, is `All` if any branch is, sorts,
/// deduplicates, absorbs `a OR (a AND b) = a` and factors common operands,
/// `(a AND x) OR (a AND y) = a AND (x OR y)`. Exact.
pub(crate) fn or(items: impl IntoIterator<Item = GramQuery>) -> GramQuery {
    let flattened = items
        .into_iter()
        .try_fold(Vec::new(), |mut branches, item| {
            match item {
                GramQuery::None => {}
                GramQuery::All => return None,
                GramQuery::Or(nested) => branches.extend(nested.0),
                GramQuery::Gram(_) | GramQuery::And(_) => branches.push(item),
            }
            Some(branches)
        });
    let Some(mut branches) = flattened else {
        return GramQuery::All;
    };
    branches.sort();
    branches.dedup();
    // A branch whose operands include another branch's implies it. Distinct
    // branches have distinct operand sets, so the inclusion is strict and the
    // minimal branches stay.
    let absorbed = branches
        .iter()
        .map(|branch| {
            branches.iter().any(|other| {
                other != branch
                    && conjuncts(other)
                        .iter()
                        .all(|c| conjuncts(branch).binary_search(c).is_ok())
            })
        })
        .collect::<Vec<_>>();
    let branches = branches
        .into_iter()
        .zip(absorbed)
        .filter_map(|(branch, absorbed)| (!absorbed).then_some(branch))
        .collect::<Vec<_>>();
    let common = match branches.split_first() {
        Some((first, rest)) => conjuncts(first)
            .iter()
            .filter(|c| {
                rest.iter()
                    .all(|branch| conjuncts(branch).binary_search(c).is_ok())
            })
            .cloned()
            .collect::<BTreeSet<_>>(),
        None => BTreeSet::new(),
    };
    if branches.len() < 2 || common.is_empty() {
        return collapse(branches, GramQuery::None, GramQuery::Or);
    }
    // Collected so the recursive call is `or::<Vec<_>>` again instead of a
    // new iterator type per level.
    let rest = or(branches
        .iter()
        .map(|branch| {
            and(conjuncts(branch)
                .iter()
                .filter(|c| !common.contains(*c))
                .cloned())
        })
        .collect::<Vec<_>>());
    and(common.into_iter().chain([rest]))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn exact(text: &str) -> GramQuery {
        let chars = text.chars().collect::<Vec<_>>();
        GramQuery::Gram(Gram::exact([chars[0], chars[1], chars[2]]))
    }

    fn folded(text: &str) -> GramQuery {
        let chars = text.chars().collect::<Vec<_>>();
        GramQuery::Gram(Gram::folded([chars[0], chars[1], chars[2]]))
    }

    #[test]
    fn and_flattens_drops_all_and_short_circuits_none() {
        let (a, b, c) = (exact("aaa"), exact("bbb"), exact("ccc"));
        assert_eq!(and([]), GramQuery::All);
        assert_eq!(and([GramQuery::All, a.clone()]), a);
        assert_eq!(
            and([a.clone(), GramQuery::None, b.clone()]),
            GramQuery::None
        );
        let nested = and([b.clone(), c.clone()]);
        assert_eq!(
            and([c.clone(), nested, a.clone(), a.clone()]).to_string(),
            r#"AND("aaa", "bbb", "ccc")"#
        );
    }

    #[test]
    fn and_absorbs_ors_a_gram_operand_satisfies() {
        let (a, b, c) = (exact("aaa"), exact("bbb"), exact("ccc"));
        assert_eq!(and([a.clone(), or([a.clone(), b.clone()])]), a);
        // A branch that is an `And` of gram operands is satisfied too.
        let branch = and([a.clone(), b.clone()]);
        assert_eq!(
            and([a.clone(), b.clone(), or([branch, c.clone()])]),
            and([a.clone(), b.clone()])
        );
        // An `Or` operand never satisfies another `Or`.
        let kept = and([or([a.clone(), b.clone()]), or([a.clone(), c.clone()])]);
        assert_eq!(
            kept.to_string(),
            r#"AND(OR("aaa", "bbb"), OR("aaa", "ccc"))"#
        );
    }

    #[test]
    fn or_flattens_drops_none_and_short_circuits_all() {
        let (a, b) = (exact("aaa"), exact("bbb"));
        assert_eq!(or([]), GramQuery::None);
        assert_eq!(or([GramQuery::None, a.clone()]), a);
        assert_eq!(or([a.clone(), GramQuery::All]), GramQuery::All);
        assert_eq!(
            or([b.clone(), or([a.clone(), b.clone()])]).to_string(),
            r#"OR("aaa", "bbb")"#
        );
    }

    #[test]
    fn or_absorbs_branches_that_imply_another() {
        let (a, b, c) = (exact("aaa"), exact("bbb"), exact("ccc"));
        assert_eq!(or([a.clone(), and([a.clone(), b.clone()])]), a);
        assert_eq!(
            or([
                and([a.clone(), b.clone()]),
                and([a.clone(), b.clone(), c.clone()])
            ]),
            and([a.clone(), b.clone()])
        );
    }

    #[test]
    fn or_factors_common_operands() {
        let (a, b, c, d) = (exact("aaa"), exact("bbb"), exact("ccc"), exact("ddd"));
        let factored = or([
            and([a.clone(), b.clone(), c.clone()]),
            and([a.clone(), b.clone(), d.clone()]),
        ]);
        assert_eq!(
            factored.to_string(),
            r#"AND("aaa", "bbb", OR("ccc", "ddd"))"#
        );
        // No common operand: a plain `Or`.
        assert_eq!(
            or([and([a.clone(), b.clone()]), and([c.clone(), d.clone()])]).to_string(),
            r#"OR(AND("aaa", "bbb"), AND("ccc", "ddd"))"#
        );
    }

    #[test]
    fn display_names_fields_and_escapes() {
        assert_eq!(GramQuery::None.to_string(), "NONE");
        assert_eq!(GramQuery::All.to_string(), "ALL");
        assert_eq!(exact("a\"\t").to_string(), r#""a\"\t""#);
        assert_eq!(folded("a\tb").to_string(), r#"f"A B""#);
    }

    #[test]
    fn leaves_and_grams_count_every_operand() {
        let (a, b, c) = (exact("aaa"), exact("bbb"), folded("ccc"));
        let query = and([
            a.clone(),
            or([b.clone(), c.clone()]),
            or([a.clone(), c.clone()]),
        ]);
        // `a` satisfies `OR(a, c)`, so only `OR(b, c)` stays.
        assert_eq!(query.leaves(), 3);
        assert_eq!(query.grams().len(), 3);
        assert_eq!(GramQuery::None.grams(), BTreeSet::new());
        assert_eq!(GramQuery::None.leaves(), 0);
    }

    #[test]
    fn conjuncts_of_a_non_and_is_itself() {
        assert_eq!(conjuncts(&GramQuery::None), [GramQuery::None]);
        assert_eq!(conjuncts(&GramQuery::All), [GramQuery::All]);
    }

    #[test]
    fn operands_expose_their_items() {
        let operands = Operands(vec![exact("aaa"), exact("bbb")]);
        assert_eq!(
            and([exact("bbb"), exact("aaa")]),
            GramQuery::And(operands.clone())
        );
        assert_eq!(operands.as_slice(), [exact("aaa"), exact("bbb")]);
        assert_eq!(operands.into_vec(), [exact("aaa"), exact("bbb")]);
    }

    #[test]
    fn case_sensitive_literals_plan_distinct_exact_grams() {
        assert_eq!(GramQuery::literal("", false), GramQuery::All);
        assert_eq!(GramQuery::literal("abc", false), exact("abc"));
        assert_eq!(
            GramQuery::literal("aaaa", false),
            exact("aaa"),
            "repeated windows are one gram"
        );
        // Every gram of a long literal stays: the executor picks the rarest.
        let long = "abcdefghijklmnopqrstuvwxyz".repeat(4);
        assert_eq!(GramQuery::literal(&long, false).leaves(), 26);
        let distinct = (0..200u32)
            .filter_map(|n| char::from_u32(0x4E00 + n))
            .collect::<String>();
        assert_eq!(GramQuery::literal(&distinct, false).leaves(), 198);
    }

    #[test]
    fn case_insensitive_literals_plan_folded_grams_for_cased_windows() {
        assert_eq!(GramQuery::literal("ab", true), GramQuery::All);
        // Every orbit of K/k/KELVIN SIGN and s/S/LONG S folds to one gram.
        assert_eq!(GramQuery::literal("kSs", true), folded("KSS"));
        assert_eq!(
            GramQuery::literal("\u{212A}ſs", true),
            GramQuery::literal("kss", true)
        );
        // Uncased windows keep their exact gram; digits stay precise.
        assert_eq!(
            GramQuery::literal("NCT 123", true).to_string(),
            r#"AND(" 12", "123", f"CT ", f"NCT", f"T 0")"#
        );
        assert_eq!(GramQuery::literal("日本語", true), exact("日本語"));
        // `(?i)` of a 4 KiB literal stays one gram per window.
        let long = "hazard ratio ".repeat(300);
        let plan = GramQuery::literal(&long, true);
        assert!(plan
            .grams()
            .iter()
            .all(|gram| gram.field() == GramField::Folded));
    }
}
