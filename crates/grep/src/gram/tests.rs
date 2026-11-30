//! Properties of the gram module as a whole: no false negatives for literal
//! plans, and normalisation, `simplify` and `cap` never narrowing a query.

use proptest::prelude::*;
use proptest::sample;

use super::query::{and, or};
use super::simplify::{cap, simplify};
use super::*;
use crate::{Matcher, Pattern, PatternKind};

/// Scalars whose grams collide under the fold: case orbits (K, k and KELVIN
/// SIGN; s, S and LONG S; the micro and Greek mu; the three sigmas; four
/// thetas; sharp s), digits from three scripts, four kinds of
/// `White_Space`, scalars without a simple case fold, and multi-byte text.
const ALPHABET: &[char] = &[
    'a', 'A', 'b', 'B', 'k', 'K', '\u{212A}', 's', 'S', 'ſ', 'µ', 'μ', 'Μ', 'σ', 'ς', 'Σ', 'θ',
    'ϑ', 'Θ', 'ϴ', 'ß', 'ẞ', 'i', 'I', 'İ', 'ı', '0', '7', '\u{663}', '\u{FF13}', ' ', '\t',
    '\u{A0}', '\u{3000}', '-', '"', ':', '日', '😀',
];

/// Scalars `(?i)` matches alike, to write a variant of a needle into a
/// haystack. The matcher, not this list, decides what matches.
const CASE_ORBITS: &[&[char]] = &[
    &['a', 'A'],
    &['b', 'B'],
    &['k', 'K', '\u{212A}'],
    &['s', 'S', 'ſ'],
    &['µ', 'μ', 'Μ'],
    &['σ', 'ς', 'Σ'],
    &['θ', 'ϑ', 'Θ', 'ϴ'],
    &['ß', 'ẞ'],
    &['i', 'I'],
];

/// A small alphabet for random queries, so that random documents hold many
/// of their grams.
const SMALL: &[char] = &['a', 'A', '\u{212A}', '1', ' '];

fn text(
    alphabet: &'static [char],
    length: std::ops::Range<usize>,
) -> impl Strategy<Value = String> {
    prop::collection::vec(sample::select(alphabet), length)
        .prop_map(|chars| chars.into_iter().collect())
}

/// Random documents over [`SMALL`].
pub(super) fn documents() -> impl Strategy<Value = DocumentGrams> {
    text(SMALL, 0..32).prop_map(|text| index_grams(&text))
}

/// Random queries over [`SMALL`], built with the normalising constructors.
pub(super) fn queries() -> impl Strategy<Value = GramQuery> {
    let gram = (
        sample::select(SMALL),
        sample::select(SMALL),
        sample::select(SMALL),
        any::<bool>(),
    )
        .prop_map(|(a, b, c, is_folded)| {
            GramQuery::Gram(if is_folded {
                Gram::folded([a, b, c])
            } else {
                Gram::exact([a, b, c])
            })
        });
    let leaf = prop_oneof![
        14 => gram,
        1 => Just(GramQuery::All),
        1 => Just(GramQuery::None),
    ];
    leaf.prop_recursive(4, 48, 4, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 1..5).prop_map(and),
            prop::collection::vec(inner, 1..5).prop_map(or),
        ]
    })
}

/// Panic unless `query` is in the normal form [`GramQuery`] documents.
fn assert_normal(query: &GramQuery) {
    let (operands, nested_same): (&[GramQuery], fn(&GramQuery) -> bool) = match query {
        GramQuery::None | GramQuery::All | GramQuery::Gram(_) => return,
        GramQuery::And(operands) => (operands.as_slice(), |q| matches!(q, GramQuery::And(_))),
        GramQuery::Or(operands) => (operands.as_slice(), |q| matches!(q, GramQuery::Or(_))),
    };
    assert!(operands.len() >= 2, "{query}");
    assert!(operands.windows(2).all(|pair| pair[0] < pair[1]), "{query}");
    assert!(
        operands
            .iter()
            .all(|operand| !nested_same(operand)
                && !matches!(operand, GramQuery::None | GramQuery::All)),
        "{query}"
    );
    operands.iter().for_each(assert_normal);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(20_000))]

    /// `is_match(literal) => literal plan holds on index_grams(haystack)`.
    #[test]
    fn literal_plans_admit_every_match(
        needle in text(ALPHABET, 1..10),
        prefix in text(ALPHABET, 0..12),
        suffix in text(ALPHABET, 0..12),
        picks in prop::collection::vec(any::<sample::Index>(), 10),
        insert in any::<bool>(),
        case_insensitive in any::<bool>(),
    ) {
        let variant = needle
            .chars()
            .zip(&picks)
            .map(|(c, pick)| {
                CASE_ORBITS
                    .iter()
                    .find(|orbit| case_insensitive && orbit.contains(&c))
                    .map_or(c, |orbit| *pick.get(orbit))
            })
            .collect::<String>();
        let haystack = if insert {
            format!("{prefix}{variant}{suffix}")
        } else {
            format!("{prefix}{suffix}")
        };
        let matcher = Matcher::compile(Pattern {
            kind: PatternKind::Literal,
            text: &needle,
            case_insensitive,
        })
        .expect("a non-empty literal compiles");
        let plan = GramQuery::literal(&needle, case_insensitive);
        prop_assert!(!insert || matcher.is_match(&haystack), "{needle:?} not in {haystack:?}");
        prop_assert!(
            !matcher.is_match(&haystack) || plan.eval(&index_grams(&haystack)),
            "{needle:?} (?i)={case_insensitive} matches {haystack:?} but plan {plan} rejects it"
        );
        assert_normal(&plan);
    }

    #[test]
    fn index_grams_are_the_sorted_distinct_windows(text in text(ALPHABET, 0..40)) {
        let chars = text.chars().collect::<Vec<_>>();
        let windows = |fold: fn(char) -> char| {
            let mut codes = chars
                .windows(3)
                .map(|window| pack(fold(window[0]), fold(window[1]), fold(window[2])))
                .collect::<Vec<_>>();
            codes.sort_unstable();
            codes.dedup();
            codes
        };
        let (document, exact, folded) = (index_grams(&text), windows(|c| c), windows(fold_v1));
        prop_assert_eq!(document.exact(), exact.as_slice());
        prop_assert_eq!(document.folded(), folded.as_slice());
    }

    /// R-a: a case-sensitive literal planned over both fields simplifies to
    /// its exact grams.
    #[test]
    fn case_sensitive_literals_are_both_fields_simplified(text in text(ALPHABET, 0..12)) {
        let chars = text.chars().collect::<Vec<_>>();
        let both = and(chars.windows(3).flat_map(|window| {
            let window = [window[0], window[1], window[2]];
            [GramQuery::Gram(Gram::exact(window)), GramQuery::Gram(Gram::folded(window))]
        }));
        prop_assert_eq!(
            cap(simplify(both), MAX_LEAVES),
            GramQuery::literal(&text, false)
        );
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(5_000))]

    #[test]
    fn and_and_or_are_exact(items in prop::collection::vec(queries(), 0..5), document in documents()) {
        let all = items.iter().all(|item| item.eval(&document));
        let any = items.iter().any(|item| item.eval(&document));
        let (conjunction, disjunction) = (and(items.clone()), or(items));
        assert_normal(&conjunction);
        assert_normal(&disjunction);
        prop_assert_eq!(conjunction.eval(&document), all);
        prop_assert_eq!(disjunction.eval(&document), any);
    }

    #[test]
    fn simplify_and_cap_only_widen(
        query in queries(),
        document in documents(),
        budget in 0..10usize,
    ) {
        let simplified = simplify(query.clone());
        let capped = cap(simplified.clone(), budget);
        assert_normal(&simplified);
        assert_normal(&capped);
        prop_assert!(!query.eval(&document) || simplified.eval(&document), "{query} -> {simplified}");
        prop_assert!(!simplified.eval(&document) || capped.eval(&document), "{simplified} -> {capped}");
        prop_assert_eq!(simplify(simplified.clone()), simplified.clone(), "simplify is idempotent");
    }
}

#[test]
fn case_insensitive_variants_match_and_are_admitted() {
    for (needle, haystack) in [
        ("kelvin", "5 \u{212A}ELVIN"),
        ("STRASSE", "die straſſe"),
        ("µs", "12 μS latency"),
        ("ΣΟΦΙΑ", "σοφια"),
        ("hazard ratio", "HAZARD RATIO 0.7"),
        ("ϴeta", "θETA"),
        ("ẞ12", "ß12"),
    ] {
        let matcher = Matcher::compile(Pattern {
            kind: PatternKind::Literal,
            text: needle,
            case_insensitive: true,
        })
        .expect("a non-empty literal compiles");
        assert!(matcher.is_match(haystack), "{needle} in {haystack}");
        let plan = GramQuery::literal(needle, true);
        assert!(plan.eval(&index_grams(haystack)), "{needle}: {plan}");
    }
}

#[test]
fn literal_plan_sizes_match_the_design() {
    // `(?i)hazard ratio` reads 10 folded grams instead of 68 exact ones.
    let plan = GramQuery::literal("hazard ratio", true);
    assert_eq!(plan.leaves(), 10);
    assert!(plan
        .grams()
        .iter()
        .all(|gram| gram.field() == GramField::Folded));
    assert_eq!(GramQuery::literal("BRCA1", false).leaves(), 3);
}

#[test]
fn golden_packing_and_document_grams() {
    // Frozen with scheme V1: the packing and the grams of a fixed text.
    assert_eq!(Scheme::V1.byte(), 0x01);
    assert_eq!(pack('a', 'b', 'c'), 0x0001_8400_0C40_0063);
    let document = index_grams("Ab\u{212A}\u{663}\u{A0}");
    assert_eq!(
        document.exact(),
        [
            pack('A', 'b', '\u{212A}'),
            pack('b', '\u{212A}', '\u{663}'),
            pack('\u{212A}', '\u{663}', '\u{A0}'),
        ]
    );
    assert_eq!(
        document.folded(),
        [
            pack('A', 'B', 'K'),
            pack('B', 'K', '0'),
            pack('K', '0', ' ')
        ]
    );
}

#[test]
fn gram_accessors_round_trip() {
    let gram = Gram::exact(['\0', '\u{10FFFF}', 'é']);
    assert_eq!(gram.chars(), ['\0', '\u{10FFFF}', 'é']);
    assert_eq!(gram.code(), pack('\0', '\u{10FFFF}', 'é'));
    assert_eq!(gram.field(), GramField::Exact);
    assert_eq!(gram.to_folded(), Gram::folded(['\0', '\u{10FFFF}', 'É']));
    assert_eq!(gram.to_folded().to_folded(), gram.to_folded());
    assert_eq!(Scheme::from_byte(0x00), None);
    assert_eq!(Scheme::from_byte(Scheme::V1.byte()), Some(Scheme::V1));
}
