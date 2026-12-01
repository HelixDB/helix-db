//! The gram plan of a regex: Russ Cox's codesearch analysis over the
//! regex-syntax HIR that [`crate::parse_pattern`] returns, run once per gram
//! field and combined.
//!
//! # Contract
//!
//! For every text `t` and pattern HIR `h`: if `h` matches a substring of `t`,
//! then [`plan()`]`(h)` holds on [`super::index_grams`]`(t)`. A full match
//! (`=~`, [`crate::Matcher::compile_full_match_hir`]) matches `t` itself, which
//! is a substring of `t`, so the same plan serves both anchorings. Look
//! assertions (`^`, `$`, `\b`, `\A`, `\z`) consume nothing and plan as the
//! empty string, so the anchors `=~` adds change nothing either.
//!
//! # Why there are no false negatives
//!
//! Each field `F` reads the text through a per-scalar fold `f_F`: the
//! identity for [`GramField::Exact`] and [`super::fold_v1()`] for
//! [`GramField::Folded`]. Because the fold is per scalar, `f(m)` is a substring
//! of `f(t)` whenever `m` is a substring of `t`, so every gram of `f(m)` is a
//! gram of `f(t)` in that field. It is therefore enough to show that the plan
//! holds on the grams of `f(m)` for every match `m`.
//!
//! **N1 (per node).** For each HIR node the analysis keeps an [`Info`]: a
//! flag `can_empty`, a [`Shape`] and a conjunction `matches`. For every string
//! `s` the node matches:
//!
//! - if `s` is empty, `can_empty` is set (it may also be set otherwise);
//! - [`Shape::Exact`]: `f(s)` is one of the set's strings;
//! - [`Shape::Affixes`]: `f(s)` starts with one of `prefix` and ends with one
//!   of `suffix`;
//! - every conjunct of `matches` holds on the grams of `f(s)`.
//!
//! When `can_empty` is set, the exact set, or both affix sets, hold `""`: only
//! `""` is a prefix of the empty string, and crossing a set with the next
//! node's relies on it. `simplify` asserts this at every node.
//!
//! Each constructor keeps N1:
//!
//! - *Empty, Look*: only `""`; exact `{""}`.
//! - *Literal*: exact `{f(text)}`. A literal is valid UTF-8 in UTF-8 mode; if
//!   the checked conversion ever failed, the node would be "anything".
//! - *Class*: exact set of the folded members, each folded separately (N3). A
//!   class over [`MAX_CLASS_SCALARS`] scalars, with more than [`MAX_CLASS`]
//!   folded members, or with no members, is "any one scalar": affixes `{""}`,
//!   which every string satisfies.
//! - *Concat `xy`*: a match is `ab` with `a` matched by `x` and `b` by `y`, and
//!   `f(ab) = f(a)f(b)`. Exact sets cross. A prefix of `f(ab)` is a string of
//!   `x`'s exact set followed by a prefix of `b`, a prefix of `a`, or, when `a`
//!   can be empty, a prefix (or exact string) of `b`; suffixes mirror this.
//!   `matches` is the `And` of both sides' conjuncts, since `f(a)` and `f(b)`
//!   are substrings of `f(ab)`. When neither side can be empty, `f(ab)`
//!   contains some suffix of `f(a)` followed by some prefix of `f(b)`, so the
//!   grams spanning the boundary are added.
//! - *Alternation*: a match is a match of one side. Exact sets and affix sets
//!   union, an exact side's strings join the other side's affixes, and
//!   `matches` is the `Or` of both sides' conjunctions (after an exact side has
//!   added its own grams). No branch is ever dropped.
//! - *Repetition* `x{n,m}`: with `n = 0` it is the alternation of `x` and
//!   `""` (`m <= 1`) or "anything" (`can_empty`, affixes `{""}`, no
//!   conjuncts). With `n >= 1` every match is `k >= n` consecutive matches of
//!   `x`, so it contains, starts with and ends with `c = min(n, 3)`
//!   consecutive matches: the plan of `x^c`, whose exact set becomes both the
//!   prefix and the suffix set unless `m = n = c`.
//! - *Capture*: its sub-expression.
//!
//! Turning knowledge into conjuncts (`simplify`) is sound by N1: when every
//! string of a set has three or more scalars and every match folds to a string
//! starting with, ending with or equal to one of them, the match holds the
//! grams of one of them, so `Or` over the set of `And` of its grams holds. Sets
//! are then only shortened to a prefix (or suffix) of each string, or replaced
//! by the grams every string shares, both of which keep N1.
//!
//! **N2 (only widening).** The query has no negation. The only losses are
//! `All`, a dropped `And` conjunct ([`super::simplify`]'s rules, `cap`, the
//! pruning of an `Or` over [`MAX_LEAVES`] leaves, the executor's choice of
//! rarest grams) and shortened prefix and suffix sets. An `Or` branch is never
//! dropped.
//!
//! **N3 (fold consistency).** The index and the plan use the same frozen
//! [`super::fold_v1()`]. `(?i)` is expanded by regex-syntax into classes, and the
//! folded field folds each class member separately, so if regex-syntax's case
//! folding ever drifts from `fold_v1` the class only gains folded members (an
//! extra `Or` branch); none is lost. The exact field does not fold at all.
//!
//! The two fields' plans are `And`ed: each holds on its own field, so both
//! hold. `simplify` then drops redundant conjuncts and `cap` bounds the
//! leaves, both by N2.
//!
//! # Limits
//!
//! Exact sets hold at most [`MAX_EXACT`] strings of at most
//! [`MAX_EXACT_SCALARS`] scalars, and affix sets at most [`MAX_SET`] strings of
//! at most two scalars, so a cross product holds at most 4096 strings of at
//! most 128 scalars. A set of more than [`MAX_LEAVES`] strings contributes
//! only the grams its strings share, and an `Or` over [`MAX_LEAVES`] leaves
//! becomes `All`, so `or` never sees more than twice [`MAX_LEAVES`] branches.
//! A repetition normalises its conjuncts before copying them, so nesting
//! does not multiply them. Planning a 4 KiB pattern takes well under 100 ms
//! in a release build.

use std::collections::BTreeSet;

use regex_syntax::hir::{self, Hir, HirKind};

use super::query::{self, GramQuery};
use super::{fold_v1, pack, simplify, Gram, GramField, MAX_LEAVES};

/// Most strings an exact set holds before it becomes prefixes and suffixes.
const MAX_EXACT: usize = 64;
/// Longest string an exact set holds before it becomes prefixes and suffixes.
/// It bounds the cross product of two exact sets.
const MAX_EXACT_SCALARS: usize = 64;
/// Most strings a prefix or suffix set holds.
const MAX_SET: usize = 64;
/// Most distinct folded members a class is enumerated into.
const MAX_CLASS: usize = 16;
/// Most scalars a class is enumerated over.
const MAX_CLASS_SCALARS: u32 = 4096;

/// The gram plan of a pattern HIR from [`crate::parse_pattern`], for
/// unanchored search and for full matches alike.
///
/// The plan is `cap(simplify(And(exact field plan, folded field plan)))`: the
/// exact field keeps case-sensitive literals precise, the folded field gives
/// one gram per window for `(?i)`, `\d` and `\s`, and the redundancy rules
/// drop whichever of the two is implied. A pattern without three consecutive
/// known scalars, or one whose `Or` would outgrow [`MAX_LEAVES`] leaves, plans
/// to [`GramQuery::All`].
///
/// ```
/// use helix_grep::gram::{self, GramQuery};
/// use helix_grep::{Pattern, PatternKind};
///
/// let plan = |text: &str| {
///     gram::plan(
///         &helix_grep::parse_pattern(Pattern {
///             kind: PatternKind::Regex,
///             text,
///             case_insensitive: false,
///         })
///         .unwrap(),
///     )
/// };
/// assert_eq!(
///     plan(r"NCT\d{8}").to_string(),
///     r#"AND("NCT", f"000", f"CT0", f"T00")"#
/// );
/// assert_eq!(
///     plan("(?i)brca1").to_string(),
///     r#"AND(f"BRC", f"CA0", f"RCA")"#
/// );
/// assert_eq!(
///     plan("(cat|dog)s").to_string(),
///     r#"OR(AND("ats", "cat"), AND("dog", "ogs"))"#
/// );
/// assert_eq!(plan(r"\w+"), GramQuery::All);
/// assert_eq!(plan("ab"), GramQuery::All);
///
/// let document = gram::index_grams("trial NCT01234567 registered");
/// assert!(plan(r"NCT\d{8}").eval(&document));
/// assert!(!plan(r"NCT\d{9}x").eval(&document));
/// ```
pub fn plan(hir: &Hir) -> GramQuery {
    simplify::cap(simplify::simplify(both_fields(hir)), MAX_LEAVES)
}

/// The `And` of the two fields' plans, before the redundancy rules and the
/// cap.
pub(super) fn both_fields(hir: &Hir) -> GramQuery {
    query::and([GramField::Exact, GramField::Folded].map(|field| Field(field).plan(hir)))
}

/// Scalars, after the field's fold.
type Text = Vec<char>;
type TextSet = BTreeSet<Text>;

/// What every string a HIR node matches satisfies (N1 in the module docs).
#[derive(Debug, Clone)]
struct Info {
    /// Set whenever the node can match the empty string.
    can_empty: bool,
    shape: Shape,
    /// Conjuncts every match's grams satisfy. Kept as a list so that a long
    /// concatenation normalises its `And` once instead of once per node.
    matches: Vec<GramQuery>,
}

/// What is known about the folded text of a match.
#[derive(Debug, Clone)]
enum Shape {
    /// Every match folds to one of these strings.
    Exact(TextSet),
    /// Every match folds to a string that starts with one of `prefix` and
    /// ends with one of `suffix`.
    Affixes { prefix: TextSet, suffix: TextSet },
}

impl Info {
    /// Only the empty string.
    fn empty_string() -> Self {
        Self {
            can_empty: true,
            shape: Shape::Exact(TextSet::from([Text::new()])),
            matches: Vec::new(),
        }
    }

    /// Any string at all.
    fn any_match() -> Self {
        Self {
            can_empty: true,
            ..Self::any_scalar()
        }
    }

    /// Any one scalar.
    fn any_scalar() -> Self {
        Self {
            can_empty: false,
            shape: Shape::Affixes {
                prefix: TextSet::from([Text::new()]),
                suffix: TextSet::from([Text::new()]),
            },
            matches: Vec::new(),
        }
    }
}

/// One field's analysis.
#[derive(Debug, Clone, Copy)]
struct Field(GramField);

impl Field {
    fn fold(self, c: char) -> char {
        match self.0 {
            GramField::Exact => c,
            GramField::Folded => fold_v1(c),
        }
    }

    /// The plan of one field on its own.
    fn plan(self, hir: &Hir) -> GramQuery {
        let mut info = self.analyze(hir);
        self.simplify(&mut info, true);
        prune(query::and(info.matches))
    }

    fn analyze(self, hir: &Hir) -> Info {
        match hir.kind() {
            HirKind::Empty | HirKind::Look(_) => Info::empty_string(),
            HirKind::Literal(hir::Literal(bytes)) => {
                let Ok(text) = std::str::from_utf8(bytes) else {
                    return Info::any_match();
                };
                let mut info = Info {
                    can_empty: text.is_empty(),
                    shape: Shape::Exact(TextSet::from([text
                        .chars()
                        .map(|c| self.fold(c))
                        .collect()])),
                    matches: Vec::new(),
                };
                self.simplify(&mut info, false);
                info
            }
            HirKind::Class(hir::Class::Unicode(class)) => self.class(
                class
                    .ranges()
                    .iter()
                    .map(|range| (range.start(), range.end())),
            ),
            HirKind::Class(hir::Class::Bytes(class)) if class.is_ascii() => self.class(
                class
                    .ranges()
                    .iter()
                    .map(|range| (char::from(range.start()), char::from(range.end()))),
            ),
            // UTF-8 mode rejects a byte class that can match a non-ASCII
            // byte; if one ever arrived, it could match part of a scalar.
            HirKind::Class(hir::Class::Bytes(_)) => Info::any_match(),
            HirKind::Capture(capture) => self.analyze(&capture.sub),
            HirKind::Concat(subs) => subs
                .iter()
                .map(|sub| self.analyze(sub))
                .reduce(|x, y| self.concat(x, y))
                .unwrap_or_else(Info::empty_string),
            HirKind::Alternation(subs) => subs
                .iter()
                .map(|sub| self.analyze(sub))
                .reduce(|x, y| self.alternate(x, y))
                .unwrap_or_else(Info::any_match),
            HirKind::Repetition(repetition) => self.repetition(repetition),
        }
    }

    /// One scalar of the class: the exact set of its folded members, or any
    /// scalar when it is too large to enumerate or fold into a few members.
    fn class(self, ranges: impl Iterator<Item = (char, char)> + Clone) -> Info {
        let scalars = ranges
            .clone()
            .map(|(start, end)| u32::from(end) - u32::from(start) + 1)
            .sum::<u32>();
        if scalars > MAX_CLASS_SCALARS {
            return Info::any_scalar();
        }
        let members = ranges.flat_map(|(start, end)| start..=end).try_fold(
            TextSet::new(),
            |mut members, c| {
                members.insert(vec![self.fold(c)]);
                (members.len() <= MAX_CLASS).then_some(members)
            },
        );
        match members {
            // An empty class matches nothing; "any scalar" is a superset.
            Some(members) if !members.is_empty() => Info {
                can_empty: false,
                shape: Shape::Exact(members),
                matches: Vec::new(),
            },
            Some(_) | None => Info::any_scalar(),
        }
    }

    fn repetition(self, repetition: &hir::Repetition) -> Info {
        match (repetition.min, repetition.max) {
            // regex-syntax already turns `x{0}` into the empty string; as the
            // alternation of `x` and `""` it would only be wider.
            (0, Some(0 | 1)) => self.alternate(self.analyze(&repetition.sub), Info::empty_string()),
            (0, _) => Info::any_match(),
            (min, max) => {
                // Every match is `k >= min` consecutive matches of the sub, so
                // it contains, starts with and ends with `min(min, 3)` of them.
                let mut sub = self.analyze(&repetition.sub);
                // Normalised before it is copied, so that nested repetitions
                // do not multiply the conjunct list.
                sub.matches = vec![query::and(std::mem::take(&mut sub.matches))];
                let copies = min.min(3);
                let info = (1..copies).fold(sub.clone(), |info, _| self.concat(info, sub.clone()));
                if max == Some(min) && min <= 3 {
                    // Exactly `min` copies, all unrolled.
                    return info;
                }
                let mut info = Info {
                    shape: match info.shape {
                        Shape::Exact(exact) => Shape::Affixes {
                            prefix: exact.clone(),
                            suffix: exact,
                        },
                        affixes @ Shape::Affixes { .. } => affixes,
                    },
                    ..info
                };
                self.simplify(&mut info, false);
                info
            }
        }
    }

    fn concat(self, x: Info, y: Info) -> Info {
        let (x_empty, y_empty) = (x.can_empty, y.can_empty);
        let mut matches = x.matches;
        matches.extend(y.matches);
        let shape = match (x.shape, y.shape) {
            (Shape::Exact(x), Shape::Exact(y)) => Shape::Exact(cross(&x, &y)),
            (Shape::Exact(x), Shape::Affixes { prefix, suffix }) => Shape::Affixes {
                prefix: cross(&x, &prefix),
                suffix: if y_empty { union(suffix, x) } else { suffix },
            },
            (Shape::Affixes { prefix, suffix }, Shape::Exact(y)) => Shape::Affixes {
                prefix: if x_empty {
                    union(prefix, y.clone())
                } else {
                    prefix
                },
                suffix: cross(&suffix, &y),
            },
            (
                Shape::Affixes {
                    prefix: x_prefix,
                    suffix: x_suffix,
                },
                Shape::Affixes {
                    prefix: y_prefix,
                    suffix: y_suffix,
                },
            ) => {
                // Neither side empty: the match holds a suffix of `x`'s match
                // followed by a prefix of `y`'s.
                if !x_empty
                    && !y_empty
                    && x_suffix.len() <= MAX_SET
                    && y_prefix.len() <= MAX_SET
                    && min_len(&x_suffix) + min_len(&y_prefix) >= 3
                {
                    matches.push(self.trigrams(&cross(&x_suffix, &y_prefix)));
                }
                Shape::Affixes {
                    prefix: if x_empty {
                        union(x_prefix, y_prefix)
                    } else {
                        x_prefix
                    },
                    suffix: if y_empty {
                        union(y_suffix, x_suffix)
                    } else {
                        y_suffix
                    },
                }
            }
        };
        let mut info = Info {
            can_empty: x_empty && y_empty,
            shape,
            matches,
        };
        self.simplify(&mut info, false);
        info
    }

    fn alternate(self, x: Info, y: Info) -> Info {
        let (mut x_matches, mut y_matches) = (x.matches, y.matches);
        let shape = match (x.shape, y.shape) {
            (Shape::Exact(x), Shape::Exact(y)) => Shape::Exact(union(x, y)),
            (Shape::Exact(exact), Shape::Affixes { prefix, suffix }) => {
                x_matches.push(self.trigrams(&exact));
                Shape::Affixes {
                    prefix: union(prefix, exact.clone()),
                    suffix: union(suffix, exact),
                }
            }
            (Shape::Affixes { prefix, suffix }, Shape::Exact(exact)) => {
                y_matches.push(self.trigrams(&exact));
                Shape::Affixes {
                    prefix: union(prefix, exact.clone()),
                    suffix: union(suffix, exact),
                }
            }
            (
                Shape::Affixes {
                    prefix: x_prefix,
                    suffix: x_suffix,
                },
                Shape::Affixes {
                    prefix: y_prefix,
                    suffix: y_suffix,
                },
            ) => Shape::Affixes {
                prefix: union(x_prefix, y_prefix),
                suffix: union(x_suffix, y_suffix),
            },
        };
        let mut info = Info {
            can_empty: x.can_empty || y.can_empty,
            shape,
            matches: vec![prune(query::or([
                query::and(x_matches),
                query::and(y_matches),
            ]))],
        };
        self.simplify(&mut info, false);
        info
    }

    /// Turn what is known into conjuncts and keep the sets small: an exact
    /// set that is too large, too long, or long enough to plan (three
    /// scalars when `force`, four otherwise) adds its grams and becomes its
    /// strings' two-scalar prefixes and suffixes. Affix sets add their grams
    /// and keep at most two scalars, then fewer while over [`MAX_SET`].
    fn simplify(self, info: &mut Info, force: bool) {
        match &info.shape {
            Shape::Exact(exact)
                if exact.len() > MAX_EXACT
                    || exact.iter().any(|text| text.len() > MAX_EXACT_SCALARS)
                    || min_len(exact) >= 4
                    || (force && min_len(exact) >= 3) =>
            {
                info.matches.push(self.trigrams(exact));
                info.shape = Shape::Affixes {
                    prefix: exact.iter().map(|text| keep(text, 2, End::Start)).collect(),
                    suffix: exact.iter().map(|text| keep(text, 2, End::End)).collect(),
                };
            }
            Shape::Exact(_) | Shape::Affixes { .. } => {}
        }
        assert!(
            !info.can_empty
                || match &info.shape {
                    Shape::Exact(exact) => exact.contains(&Text::new()),
                    Shape::Affixes { prefix, suffix } => {
                        prefix.contains(&Text::new()) && suffix.contains(&Text::new())
                    }
                },
            "N1: a node that can match the empty string holds \"\" in its sets"
        );
        let Shape::Affixes { prefix, suffix } = &mut info.shape else {
            return;
        };
        for (set, end) in [(prefix, End::Start), (suffix, End::End)] {
            info.matches.push(self.trigrams(set));
            for scalars in [2, 1, 0] {
                if scalars < 2 && set.len() <= MAX_SET {
                    break;
                }
                *set = set.iter().map(|text| keep(text, scalars, end)).collect();
            }
        }
    }

    /// A conjunct every string with one of these texts as a substring
    /// satisfies: the `Or` over the texts of the `And` of their grams, or only
    /// the grams they all share when the `Or` would outgrow the leaf budget.
    /// `All` when some text is shorter than a gram.
    fn trigrams(self, set: &TextSet) -> GramQuery {
        if min_len(set) < 3 {
            return GramQuery::All;
        }
        let codes = |text: &Text| {
            text.windows(3)
                .map(|window| pack(window[0], window[1], window[2]))
                .collect::<BTreeSet<_>>()
        };
        let gram = |code| {
            GramQuery::Gram(Gram {
                field: self.0,
                code,
            })
        };
        if set.len() > MAX_LEAVES {
            return query::and(
                set.iter()
                    .map(codes)
                    .reduce(|common, codes| &common & &codes)
                    .unwrap_or_default()
                    .into_iter()
                    .map(gram),
            );
        }
        prune(query::or(
            set.iter()
                .map(|text| query::and(codes(text).into_iter().map(gram)))
                .collect::<Vec<_>>(),
        ))
    }
}

/// Which end of a string a set describes.
#[derive(Debug, Clone, Copy)]
enum End {
    Start,
    End,
}

/// The first (or last) `scalars` scalars of `text`, or all of a shorter text.
fn keep(text: &[char], scalars: usize, end: End) -> Text {
    let scalars = scalars.min(text.len());
    match end {
        End::Start => text[..scalars].to_vec(),
        End::End => text[text.len() - scalars..].to_vec(),
    }
}

/// Length of the shortest string; 0 for an empty set, which plans nothing.
fn min_len(set: &TextSet) -> usize {
    set.iter().map(Vec::len).min().unwrap_or(0)
}

fn cross(x: &TextSet, y: &TextSet) -> TextSet {
    x.iter()
        .flat_map(|x| y.iter().map(move |y| [x.as_slice(), y].concat()))
        .collect()
}

fn union(mut x: TextSet, y: TextSet) -> TextSet {
    x.extend(y);
    x
}

/// `All` for an `Or` over [`MAX_LEAVES`] leaves, and an `And` without such
/// `Or` operands: `cap` would drop them anyway, and dropping them early keeps
/// every later normalisation small (and can keep a sibling `Or` within the
/// budget).
fn prune(query: GramQuery) -> GramQuery {
    let oversized =
        |query: &GramQuery| matches!(query, GramQuery::Or(_)) && query.leaves() > MAX_LEAVES;
    match query {
        GramQuery::And(operands) if operands.as_slice().iter().any(oversized) => query::and(
            operands
                .into_vec()
                .into_iter()
                .filter(|operand| !oversized(operand)),
        ),
        GramQuery::Or(_) if oversized(&query) => GramQuery::All,
        GramQuery::None
        | GramQuery::All
        | GramQuery::Gram(_)
        | GramQuery::And(_)
        | GramQuery::Or(_) => query,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::{Pattern, PatternKind};

    fn hir(text: &str, kind: PatternKind, case_insensitive: bool) -> Hir {
        crate::parse_pattern(Pattern {
            kind,
            text,
            case_insensitive,
        })
        .expect("valid pattern")
    }

    fn regex(text: &str) -> GramQuery {
        plan(&hir(text, PatternKind::Regex, false))
    }

    fn field(text: &str, field: GramField) -> String {
        Field(field)
            .plan(&hir(text, PatternKind::Regex, false))
            .to_string()
    }

    #[test]
    fn plans_match_the_design_examples() {
        // Exact `NCT`, then the folded digit windows: 4 lookups, not 15.
        assert_eq!(
            regex(r"NCT\d{8}").to_string(),
            r#"AND("NCT", f"000", f"CT0", f"T00")"#
        );
        assert_eq!(regex(r"NCT[0-9]{8}"), regex(r"NCT\d{8}"));
        // `(?i)` reads one folded gram per window: 10, not 78.
        let hazard = regex("(?i)hazard ratio");
        assert_eq!(hazard.leaves(), 10);
        assert!(hazard
            .grams()
            .iter()
            .all(|gram| gram.field() == GramField::Folded));
        // A case-sensitive literal plans as its exact grams.
        assert_eq!(
            regex(r"c\.68_69delAG"),
            GramQuery::literal("c.68_69delAG", false)
        );
        assert_eq!(regex(r"c\.68_69delAG").leaves(), 10);
        assert_eq!(regex(r"[a-z]+ase\b").to_string(), r#""ase""#);
        assert_eq!(regex(r"rs\d+").to_string(), r#"f"RS0""#);
    }

    #[test]
    fn short_wide_and_unknown_patterns_plan_to_all() {
        for text in [
            "ab", r"\w+", ".*", "a.b.c", "(?s).{3}", r"[^a]{5}", "^$", "", "(?:abc)*", r"\D{4}",
        ] {
            assert_eq!(regex(text), GramQuery::All, "{text}");
        }
        // Over the leaf budget: ten alternatives of eight distinct grams.
        let wide = (0..10u32)
            .map(|n| {
                (0..10u32)
                    .filter_map(|i| char::from_u32(0x4E00 + 10 * n + i))
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("|");
        assert_eq!(regex(&wide), GramQuery::All);
        // More alternatives than an exact set holds, distinct once folded.
        let words = ('a'..='j')
            .flat_map(|a| ('a'..='j').map(move |b| format!("x{a}{b}")))
            .collect::<Vec<_>>()
            .join("|");
        assert_eq!(regex(&words), GramQuery::All);
        // Words that fold alike still plan on the folded field.
        let numbered = (0..100)
            .map(|n| format!("w{n:02}"))
            .collect::<Vec<_>>()
            .join("|");
        assert_eq!(regex(&numbered).to_string(), r#"f"W00""#);
    }

    #[test]
    fn case_insensitive_regexes_plan_like_case_insensitive_literals() {
        for needle in [
            "brca1",
            "hazard ratio",
            "nct-123",
            "kelvin",
            "STRASSE",
            "ΣΟΦΙΑ",
            "日本語",
            "ab cd",
            "c.68_69delAG",
        ] {
            for case_insensitive in [false, true] {
                assert_eq!(
                    plan(&hir(needle, PatternKind::Literal, case_insensitive)),
                    GramQuery::literal(needle, case_insensitive),
                    "{needle} (?i)={case_insensitive}"
                );
            }
        }
    }

    #[test]
    fn alternation_keeps_every_branch() {
        assert_eq!(
            regex("(cat|dog)s").to_string(),
            r#"OR(AND("ats", "cat"), AND("dog", "ogs"))"#
        );
        // An optional part absorbs into the shorter branch.
        assert_eq!(regex("(?:abc)?def").to_string(), r#""def""#);
        assert_eq!(
            regex("(?-u:[a-c])bc").to_string(),
            r#"OR("abc", "bbc", "cbc")"#
        );
        // A branch without grams makes the alternation plan to `All`.
        assert_eq!(regex("abc|x"), GramQuery::All);
        // R-b keeps the folded `Or` that a `(?i)` branch's variants imply.
        assert_eq!(regex("(?i:cat)|dog").to_string(), r#"OR(f"CAT", f"DOG")"#);
    }

    #[test]
    fn looks_and_repetitions() {
        assert_eq!(regex(r"^abc$"), regex("abc"));
        assert_eq!(regex(r"\babc\b"), regex("abc"));
        assert_eq!(regex(r"\Aabc\z"), regex("abc"));
        assert_eq!(regex("(?m)^abc"), regex("abc"));
        assert_eq!(
            regex("(?:abc){2,}").to_string(),
            r#"AND("abc", "bca", "cab")"#
        );
        assert_eq!(regex("(?:ab){2}").to_string(), r#"AND("aba", "bab")"#);
        assert_eq!(regex("(?:ab){1,2}c").to_string(), r#""abc""#);
        assert_eq!(regex("x(?:ab){0,1}c"), GramQuery::All);
        assert_eq!(regex("(?:abc){0}def").to_string(), r#""def""#);
        // `x+` holds at least one copy, so its grams.
        assert_eq!(regex("(?:abcd)+"), regex("abcd"));
    }

    #[test]
    fn fields_fold_classes_separately() {
        // The exact field cannot enumerate `\d`; the folded field folds it.
        assert_eq!(field(r"\d{3}", GramField::Exact), "ALL");
        assert_eq!(field(r"\d{3}", GramField::Folded), r#"f"000""#);
        assert_eq!(
            field(r"\s+ab\s", GramField::Folded),
            r#"AND(f" AB", f"AB ")"#
        );
        assert_eq!(
            field(r"[\u{660}-\u{669}]{3}", GramField::Folded),
            r#"f"000""#
        );
        // `(?i)` classes fold to one member.
        assert_eq!(field("(?i)kss", GramField::Folded), r#"f"KSS""#);
        assert_eq!(field("(?i)ks", GramField::Exact), "ALL");
        // A class with too many folded members is any scalar.
        assert_eq!(field("[a-q]bc", GramField::Folded), "ALL");
        assert_eq!(
            field("[a-p]bc", GramField::Folded).matches('"').count(),
            2 * 16
        );
    }

    #[test]
    fn helpers_handle_short_empty_and_large_inputs() {
        assert_eq!(keep(&['a', 'b', 'c'], 2, End::Start), ['a', 'b']);
        assert_eq!(keep(&['a', 'b', 'c'], 2, End::End), ['b', 'c']);
        assert_eq!(keep(&['a'], 2, End::End), ['a']);
        assert_eq!(min_len(&TextSet::new()), 0);
        let exact = Field(GramField::Exact);
        assert_eq!(exact.trigrams(&TextSet::new()), GramQuery::All);
        assert_eq!(
            exact.trigrams(&TextSet::from([vec!['a', 'b']])),
            GramQuery::All
        );
        // More strings than the leaf budget: only the grams they share.
        let shared = (0..100u32)
            .filter_map(|n| char::from_u32(0x4E00 + n))
            .map(|c| vec!['x', 'y', 'z', c])
            .collect::<TextSet>();
        assert_eq!(exact.trigrams(&shared).to_string(), r#""xyz""#);
        assert_eq!(
            prune(query::and([
                GramQuery::Gram(Gram::exact(['a', 'b', 'c'])),
                query::or(
                    (0..65u32)
                        .filter_map(char::from_u32)
                        .map(|c| GramQuery::Gram(Gram::exact([c, c, c])))
                ),
            ]))
            .to_string(),
            r#""abc""#
        );
        assert!(
            exact.analyze(&Hir::literal(vec![0xFF_u8])).can_empty,
            "invalid UTF-8 is anything"
        );
        // A byte class reaching past ASCII could match part of a scalar.
        let high = Hir::class(hir::Class::Bytes(hir::ClassBytes::new([
            hir::ClassBytesRange::new(b'a', 0x80),
        ])));
        assert!(
            exact.analyze(&high).can_empty,
            "a non-ASCII byte class is anything"
        );
        // An empty class matches nothing; any scalar is a superset.
        assert_eq!(regex(r"[^\s\S]abc"), regex(".abc"));
        assert!(!exact.analyze(&Hir::alternation(Vec::new())).can_empty);
    }

    #[test]
    fn adversarial_patterns_plan_quickly() {
        let patterns = [
            format!("(?i){}", "hazard ratio ".repeat(300)),
            r"\d".repeat(2000),
            "[a-p]".repeat(800),
            format!("(?i){}", "[a-p]".repeat(800)),
            (0..800)
                .map(|n| format!("{n:04}"))
                .collect::<Vec<_>>()
                .join("|"),
            format!("(?:{})", "(?:a|bc|def|)".repeat(4)).repeat(60),
            format!("{}ab|c{}", "(".repeat(30), "){2,}".repeat(30)),
            "(?:(?:(?:(?:x?|abcdefghijklmnop){3}){3}){3}){3}".to_owned(),
            "(?i)(?:k|s){1,64}".repeat(100),
            format!(
                "(?:{}){{3}}",
                (0..64)
                    .map(|n| format!("{n:02}x"))
                    .collect::<Vec<_>>()
                    .join("|")
            ),
        ];
        for pattern in &patterns {
            let hir = hir(pattern, PatternKind::Regex, false);
            let started = std::time::Instant::now();
            let plan = plan(&hir);
            let elapsed = started.elapsed();
            println!("{elapsed:?} {} leaves", plan.leaves());
            assert!(elapsed < std::time::Duration::from_secs(5), "{plan}");
        }
    }
}
