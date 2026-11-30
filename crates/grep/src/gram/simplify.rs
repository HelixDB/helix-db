//! The redundancy rules and the leaf cap. Both only drop `And` operands or
//! widen to `All`, so a document the input admits is always admitted by the
//! result (no negation, so the query is monotone).

use std::collections::BTreeSet;

use super::query::{self, GramQuery};
use super::{Gram, GramField};

/// Apply the redundancy rules at every `And`, bottom up, in this order:
///
/// - **R-b** drops an operand that holds an exact gram when its folded image
///   (every gram replaced by its folded gram) has fewer leaves and the
///   folded-only operands imply that image. Under `(?i)` the operand is the
///   case preimage of its image, such as an `Or` of exact grams that all fold
///   to one folded operand `h`, so the only precision lost is the other
///   `White_Space` or `Nd` preimages; a case-sensitive alternation such as
///   `cat|CAT|dog` trades its case precision for fewer lookups. An operand no
///   cheaper than its image stays, for R-a.
/// - **R-a** drops a folded-only operand that the other operands imply. A
///   document holding an exact gram holds its folded image, so this loses
///   nothing, and a case-sensitive literal plans as exact grams only.
///
/// R-b only reads folded-only operands and only drops the others; R-a only
/// reads operands that hold an exact gram and only drops folded-only ones. So
/// neither drops an operand that justified its own drops, and R-b runs first
/// so that R-a never drops `h` because of an operand that R-b then drops.
pub(crate) fn simplify(query: GramQuery) -> GramQuery {
    let operands = match query {
        GramQuery::None | GramQuery::All | GramQuery::Gram(_) => return query,
        GramQuery::Or(branches) => {
            return query::or(branches.into_vec().into_iter().map(simplify));
        }
        GramQuery::And(operands) => operands,
    };
    let normalized = query::and(operands.into_vec().into_iter().map(simplify));
    let GramQuery::And(operands) = normalized else {
        return normalized;
    };
    let mut operands = operands.into_vec();
    let is_folded_only = |operand: &GramQuery| {
        operand
            .grams()
            .iter()
            .all(|gram| gram.field() == GramField::Folded)
    };
    let folded = Implications::of(operands.iter().filter(|operand| is_folded_only(operand)));
    operands.retain(|operand| {
        if is_folded_only(operand) {
            return true;
        }
        let image = folded_image(operand);
        !(image.leaves() < operand.leaves() && folded.imply(&image))
    });
    let exact = Implications::of(operands.iter().filter(|operand| !is_folded_only(operand)));
    operands.retain(|operand| !(is_folded_only(operand) && exact.imply(operand)));
    query::and(operands)
}

/// What a set of `And` operands implies, for the redundancy rules.
struct Implications {
    /// Grams every document satisfying the operands holds.
    grams: BTreeSet<Gram>,
    /// The operands that are not single grams.
    compounds: Vec<GramQuery>,
}

impl Implications {
    fn of<'a>(operands: impl Iterator<Item = &'a GramQuery>) -> Self {
        operands.fold(
            Self {
                grams: BTreeSet::new(),
                compounds: Vec::new(),
            },
            |mut implications, operand| {
                implications.grams.extend(implied_grams(operand));
                if !matches!(operand, GramQuery::Gram(_)) {
                    implications.compounds.push(operand.clone());
                }
                implications
            },
        )
    }

    /// Whether every document satisfying the operands satisfies `query`.
    /// Sound, not complete.
    fn imply(&self, query: &GramQuery) -> bool {
        implied_by(query, &self.grams)
            || self
                .compounds
                .iter()
                .any(|compound| implies(compound, query))
    }
}

/// The query with every gram replaced by its folded gram. A document that
/// satisfies the query satisfies its image.
fn folded_image(query: &GramQuery) -> GramQuery {
    match query {
        GramQuery::None | GramQuery::All => query.clone(),
        GramQuery::Gram(gram) => GramQuery::Gram(gram.to_folded()),
        // Collected so the recursive call does not nest iterator types.
        GramQuery::And(operands) => query::and(
            operands
                .as_slice()
                .iter()
                .map(folded_image)
                .collect::<Vec<_>>(),
        ),
        GramQuery::Or(branches) => query::or(
            branches
                .as_slice()
                .iter()
                .map(folded_image)
                .collect::<Vec<_>>(),
        ),
    }
}

/// Bound the leaves a plan spends on `Or` operands to `max_leaves`.
///
/// Gram operands of the top-level `And` always stay: each is one dictionary
/// lookup per split, and the executor intersects only the rarest, so a
/// literal plan keeps every gram. `Or` operands stay smallest first while
/// their leaves fit. A top-level `Or` over the budget becomes `All`.
pub(crate) fn cap(query: GramQuery, max_leaves: usize) -> GramQuery {
    match query {
        GramQuery::And(operands) => {
            let (grams, mut ors): (Vec<_>, Vec<_>) = operands
                .into_vec()
                .into_iter()
                .partition(|operand| matches!(operand, GramQuery::Gram(_)));
            // Stable: equal sizes keep their sorted order.
            ors.sort_by_cached_key(GramQuery::leaves);
            let mut spent = 0;
            let kept = ors.into_iter().take_while(|or| {
                spent += or.leaves();
                spent <= max_leaves
            });
            query::and(grams.into_iter().chain(kept))
        }
        GramQuery::Or(branches) => {
            let query = GramQuery::Or(branches);
            if query.leaves() > max_leaves {
                GramQuery::All
            } else {
                query
            }
        }
        GramQuery::None | GramQuery::All | GramQuery::Gram(_) => query,
    }
}

/// Grams every document that satisfies `query` holds: a gram and its folded
/// image, all of an `And`'s, and those common to every branch of an `Or`.
fn implied_grams(query: &GramQuery) -> BTreeSet<Gram> {
    match query {
        GramQuery::None | GramQuery::All => BTreeSet::new(),
        GramQuery::Gram(gram) => BTreeSet::from([*gram, gram.to_folded()]),
        GramQuery::And(operands) => operands.as_slice().iter().flat_map(implied_grams).collect(),
        GramQuery::Or(branches) => branches
            .as_slice()
            .iter()
            .map(implied_grams)
            .reduce(|common, branch| &common & &branch)
            .unwrap_or_default(),
    }
}

/// Whether every document holding all of `grams` satisfies `query`.
fn implied_by(query: &GramQuery, grams: &BTreeSet<Gram>) -> bool {
    match query {
        GramQuery::None => false,
        GramQuery::All => true,
        GramQuery::Gram(gram) => grams.contains(gram),
        GramQuery::And(operands) => operands
            .as_slice()
            .iter()
            .all(|operand| implied_by(operand, grams)),
        GramQuery::Or(branches) => branches
            .as_slice()
            .iter()
            .any(|branch| implied_by(branch, grams)),
    }
}

/// Whether every document that satisfies `a` satisfies `b`. Sound, not
/// complete: `false` may also mean "not shown".
fn implies(a: &GramQuery, b: &GramQuery) -> bool {
    match (a, b) {
        (GramQuery::None, _) | (_, GramQuery::All) => true,
        (GramQuery::All, _) | (_, GramQuery::None) => false,
        (GramQuery::Or(branches), _) => branches.as_slice().iter().all(|x| implies(x, b)),
        (_, GramQuery::And(operands)) => operands.as_slice().iter().all(|y| implies(a, y)),
        (GramQuery::And(operands), _) => {
            operands.as_slice().iter().any(|x| implies(x, b)) || or_branch_implied(a, b)
        }
        (GramQuery::Gram(x), GramQuery::Gram(y)) => x == y || x.to_folded() == *y,
        (GramQuery::Gram(_), GramQuery::Or(_)) => or_branch_implied(a, b),
    }
}

/// Whether `a` implies some branch of `b`, when `b` is an `Or`.
fn or_branch_implied(a: &GramQuery, b: &GramQuery) -> bool {
    let GramQuery::Or(branches) = b else {
        return false;
    };
    branches.as_slice().iter().any(|y| implies(a, y))
}

#[cfg(test)]
mod tests {
    use super::*;

    use proptest::prelude::*;

    use crate::gram::query::{and, or};
    use crate::gram::tests::{documents, queries};

    fn exact(text: &str) -> GramQuery {
        let chars = text.chars().collect::<Vec<_>>();
        GramQuery::Gram(Gram::exact([chars[0], chars[1], chars[2]]))
    }

    fn folded(text: &str) -> GramQuery {
        let chars = text.chars().collect::<Vec<_>>();
        GramQuery::Gram(Gram::folded([chars[0], chars[1], chars[2]]))
    }

    #[test]
    fn r_a_drops_folded_operands_exact_operands_imply() {
        let query = and([exact("Abc"), folded("ABC"), folded("XYZ")]);
        assert_eq!(simplify(query).to_string(), r#"AND("Abc", f"XYZ")"#);
        // An exact `Or` implies the folded `Or` of its images.
        let query = and([
            or([exact("abc"), exact("xyz")]),
            or([folded("abc"), folded("xyz")]),
            folded("QQQ"),
        ]);
        assert_eq!(
            simplify(query).to_string(),
            r#"AND(f"QQQ", OR("abc", "xyz"))"#
        );
        // An exact `Or` whose branches share an image implies that image.
        let shared = or([
            and([exact("abc"), exact("x1y")]),
            and([exact("aBc"), exact("x2y")]),
        ]);
        assert_eq!(simplify(and([shared.clone(), folded("ABC")])), shared);
        let query = and([or([exact("abc"), exact("xyz")]), folded("XYZ")]);
        assert_eq!(
            simplify(query.clone()),
            query,
            "an image no cheaper than its operand leaves the operand to R-a"
        );
        // A mixed operand implies too, and R-a never drops it.
        let mixed = or([exact("abc"), folded("XYZ")]);
        let query = and([mixed.clone(), or([folded("abc"), folded("XYZ")])]);
        assert_eq!(simplify(query), mixed);
        let query = and([mixed, folded("ABC")]);
        assert_eq!(
            simplify(query.clone()),
            query,
            "f\"XYZ\" does not imply f\"ABC\""
        );
    }

    #[test]
    fn r_b_drops_case_preimages_of_folded_operands() {
        let preimage = or([exact("abc"), exact("ABC"), exact("aBc")]);
        assert_eq!(
            simplify(and([preimage.clone(), folded("abc")])),
            folded("ABC")
        );
        // Without that folded operand the preimage stays.
        let query = and([preimage, folded("XYZ")]);
        assert_eq!(simplify(query.clone()), query);
        // Members that fold to two grams are not one preimage.
        let query = and([or([exact("abc"), exact("xyz")]), folded("ABC")]);
        assert_eq!(simplify(query.clone()), query);
        // Neither is an `Or` of folded grams.
        let query = and([or([folded("abc"), folded("xyz")]), folded("QQQ")]);
        assert_eq!(simplify(query.clone()), query);
        // A regex's exact field crosses case variants into an `Or` of `And`s;
        // its image is the `And` of the folded grams.
        let variants = or([
            and([exact("haz"), exact("aza")]),
            and([exact("Haz"), exact("aza")]),
            and([exact("hAz"), exact("Aza")]),
            and([exact("HAZ"), exact("AZA")]),
        ]);
        let query = and([
            variants.clone(),
            folded("HAZ"),
            folded("AZA"),
            folded("ZAR"),
        ]);
        assert_eq!(
            simplify(query).to_string(),
            r#"AND(f"AZA", f"HAZ", f"ZAR")"#
        );
        // An image the folded operands imply through an `Or`.
        let cased = or([exact("cat"), exact("CAT"), exact("dog"), exact("DOG")]);
        let query = and([cased.clone(), or([folded("cat"), folded("dog")])]);
        assert_eq!(simplify(query).to_string(), r#"OR(f"CAT", f"DOG")"#);
        // Without an implying folded operand, nothing is dropped.
        let query = and([variants, cased, folded("QQQ")]);
        assert_eq!(simplify(query.clone()), query);
    }

    #[test]
    fn folded_image_folds_every_gram() {
        assert_eq!(folded_image(&GramQuery::None), GramQuery::None);
        assert_eq!(folded_image(&GramQuery::All), GramQuery::All);
        assert_eq!(folded_image(&exact("abc")), folded("ABC"));
        assert_eq!(
            folded_image(&or([exact("abc"), and([exact("ABC"), exact("x1y")])])),
            folded("ABC")
        );
        assert_eq!(
            folded_image(&and([exact("abc"), or([exact("x1y"), exact("x2y")])])),
            and([folded("ABC"), folded("X0Y")])
        );
    }

    #[test]
    fn simplify_recurses_and_renormalizes() {
        assert_eq!(simplify(GramQuery::None), GramQuery::None);
        assert_eq!(simplify(GramQuery::All), GramQuery::All);
        assert_eq!(simplify(exact("abc")), exact("abc"));
        // R-a inside an `Or` branch.
        let query = or([and([exact("abc"), folded("abc")]), exact("xyz")]);
        assert_eq!(simplify(query).to_string(), r#"OR("abc", "xyz")"#);
        // Two operands that become equal collapse the `And`.
        let query = and([
            or([and([exact("abc"), folded("ABC")]), exact("xyz")]),
            or([exact("abc"), exact("xyz")]),
        ]);
        assert_eq!(simplify(query).to_string(), r#"OR("abc", "xyz")"#);
    }

    #[test]
    fn cap_keeps_every_gram_operand_and_the_smallest_ors() {
        let grams = (0..100u32)
            .filter_map(|n| char::from_u32(0x4E00 + n))
            .map(|c| GramQuery::Gram(Gram::exact([c, c, c])))
            .collect::<Vec<_>>();
        let small = or([exact("aaa"), exact("bbb")]);
        let large = or([exact("ccc"), exact("ddd"), exact("eee")]);
        let query = and(grams.iter().cloned().chain([small.clone(), large.clone()]));
        assert_eq!(cap(query.clone(), 5), query);
        assert_eq!(
            cap(query.clone(), 4),
            and(grams.iter().cloned().chain([small.clone()]))
        );
        assert_eq!(cap(query, 1), and(grams.iter().cloned()));
        // Only `Or`s, and none fits: `All`.
        assert_eq!(cap(and([small, large]), 1), GramQuery::All);
    }

    #[test]
    fn cap_widens_an_or_over_budget_to_all() {
        let query = or([exact("aaa"), exact("bbb"), exact("ccc")]);
        assert_eq!(cap(query.clone(), 3), query);
        assert_eq!(cap(query, 2), GramQuery::All);
        assert_eq!(cap(exact("aaa"), 0), exact("aaa"));
        assert_eq!(cap(GramQuery::None, 0), GramQuery::None);
        assert_eq!(cap(GramQuery::All, 0), GramQuery::All);
    }

    #[test]
    fn implied_grams_and_implied_by_follow_the_operators() {
        assert!(implied_grams(&GramQuery::None).is_empty());
        assert!(implied_grams(&GramQuery::All).is_empty());
        assert_eq!(
            implied_grams(&or([exact("abc"), exact("aBc")])),
            BTreeSet::from([Gram::folded(['a', 'b', 'c'])])
        );
        assert!(implied_grams(&or([exact("abc"), exact("xyz")])).is_empty());
        let grams = BTreeSet::from([Gram::exact(['a', 'b', 'c'])]);
        assert!(!implied_by(&GramQuery::None, &grams));
        assert!(implied_by(&GramQuery::All, &grams));
        assert!(implied_by(&or([exact("abc"), exact("xyz")]), &grams));
        assert!(!implied_by(&and([exact("abc"), exact("xyz")]), &grams));
    }

    #[test]
    fn implies_decomposes_both_sides() {
        let (abc, xyz) = (exact("abc"), exact("xyz"));
        assert!(implies(&GramQuery::None, &abc));
        assert!(implies(&abc, &GramQuery::All));
        assert!(!implies(&GramQuery::All, &abc));
        assert!(!implies(&abc, &GramQuery::None));
        // Gram to gram: equal, or the folded image.
        assert!(implies(&abc, &folded("ABC")));
        assert!(!implies(&folded("ABC"), &abc));
        // `Or` on the left needs every branch; `And` on the right every operand.
        assert!(implies(&or([abc.clone(), exact("aBc")]), &folded("abc")));
        assert!(!implies(&or([abc.clone(), xyz.clone()]), &folded("abc")));
        let both = and([abc.clone(), xyz.clone()]);
        assert!(implies(&both, &and([folded("abc"), folded("xyz")])));
        // `And` on the left needs one operand, or one branch of an `Or`.
        assert!(implies(&both, &xyz));
        assert!(!implies(&both, &exact("qqq")));
        assert!(implies(&both, &or([folded("abc"), exact("qqq")])));
        let either = or([
            and([abc.clone(), exact("qqq")]),
            and([xyz.clone(), exact("rrr")]),
        ]);
        assert!(!implies(&both, &either));
        let branch = or([both.clone(), exact("qqq")]);
        assert!(implies(&both, &branch));
        // A gram implies an `Or` through one branch.
        assert!(implies(&abc, &or([folded("abc"), exact("qqq")])));
        assert!(!implies(&abc, &or([exact("qqq"), exact("rrr")])));
        assert!(!or_branch_implied(&abc, &xyz));
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(5_000))]

        #[test]
        fn implications_are_sound(a in queries(), b in queries(), document in documents()) {
            for (left, right) in [
                (a.clone(), b.clone()),
                (and([a.clone(), b.clone()]), a.clone()),
                (a.clone(), or([a.clone(), b.clone()])),
                (a.clone(), simplify(a.clone())),
                (a.clone(), folded_image(&a)),
            ] {
                prop_assert!(
                    !(implies(&left, &right) && left.eval(&document)) || right.eval(&document),
                    "{left} => {right}"
                );
            }
            prop_assert!(
                !a.eval(&document) || implied_grams(&a).into_iter().all(|gram| document.contains(gram)),
                "{a}"
            );
        }
    }
}
