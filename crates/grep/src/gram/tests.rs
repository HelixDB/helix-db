//! Properties of the gram module as a whole: no false negatives for literal
//! and regex plans, and normalisation, `simplify` and `cap` never narrowing a
//! query.

use proptest::prelude::*;
use proptest::sample;
use proptest::strategy::ValueTree;
use proptest::test_runner::{TestCaseResult, TestRunner};

use super::query::{and, or};
use super::simplify::{cap, simplify};
use super::*;
use crate::{Hir, Matcher, Pattern, PatternKind};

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

/// A literal plans only its first `MAX_LITERAL_SCALARS` scalars, so a
/// runtime parameter of megabytes (a `Contains` text, or a `(?i)` literal
/// whose every window expands to its case preimages) plans in bounded time
/// and memory. Before the bound, 4 MiB of case-orbit scalars planned for
/// 28 s and 4.8 GB.
#[test]
fn long_literals_plan_their_bounded_prefix() {
    let orbits = ['k', 's', 'θ', 'ϑ', 'σ', 'µ', 'K', 'S'];
    let long = (0..4 * 1024 * 1024 / 2)
        .map(|index: usize| orbits[index.wrapping_mul(2_654_435_761) % orbits.len()])
        .collect::<String>();
    let prefix = long.chars().take(MAX_LITERAL_SCALARS).collect::<String>();
    let document = index_grams(&long);
    for case_insensitive in [false, true] {
        let plan = GramQuery::literal(&long, case_insensitive);
        assert_eq!(plan, GramQuery::literal(&prefix, case_insensitive));
        assert!(plan.eval(&document), "(?i)={case_insensitive}: {plan}");
        assert_ne!(plan, GramQuery::All);
    }
    // At the bound the whole literal is planned.
    let exact = "a1b2c3".repeat(MAX_LITERAL_SCALARS / 6) + "xyzw";
    assert_eq!(exact.chars().count(), MAX_LITERAL_SCALARS);
    assert!(GramQuery::literal(&exact, false)
        .grams()
        .contains(&Gram::exact(['y', 'z', 'w'])));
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

/// Decimal digits of five scripts, for `\d`.
const DIGITS: &[char] = &['0', '7', '\u{663}', '\u{966}', '\u{FF13}'];

/// `White_Space` of six kinds, for `\s`.
const SPACES: &[char] = &[' ', '\t', '\n', '\u{A0}', '\u{2003}', '\u{3000}'];

/// Classes the grammar writes as text, with scalars each one matches to
/// sample from: Unicode, ASCII byte, multi-script digit, `White_Space`,
/// cased-range and huge classes.
const NAMED_CLASSES: &[(&str, &[char])] = &[
    (r"\d", DIGITS),
    (r"\p{Nd}", DIGITS),
    (r"\s", SPACES),
    (r"\w", &['a', 'Z', '_', 'ſ', 'é', '\u{663}', 'μ']),
    (r"\S", &['a', 'K', '日', '😀']),
    (r"\D", &['a', ' ', 'ς']),
    (".", &['a', 'Σ', ' ', '7', '日']),
    ("[a-f]", &['a', 'c', 'f']),
    ("[A-Z]", &['A', 'K', 'S', 'Z']),
    ("[0-9]", &['0', '5', '9']),
    (r"[\x{660}-\x{669}]", &['\u{660}', '\u{663}', '\u{669}']),
    (r"[\x{FF10}-\x{FF19}]", &['\u{FF10}', '\u{FF13}']),
    ("[α-ω]", &['α', 'ς', 'σ', 'ω']),
    (r"[\x{2160}-\x{216B}]", &['\u{2160}', '\u{2165}']),
    (r"[\d\s]", &['1', ' ', '\u{663}', '\u{3000}']),
    ("[[:alpha:]]", &['a', 'Q']),
    (r"\p{Greek}", &['α', 'Σ', 'ς', 'μ']),
    ("(?-u:[a-c])", &['a', 'b', 'c']),
    (r"(?-u:\w)", &['a', 'Z', '_', '5']),
    (r"(?-u:\s)", &[' ', '\t']),
];

/// Zero-width assertions.
const LOOKS: &[&str] = &["^", "$", r"\A", r"\z", r"\b", r"\B", "(?m:^)", "(?m:$)"];

/// Group openings: capturing, non-capturing, and case flags on and off.
const GROUPS: &[&str] = &["(", "(?:", "(?i:", "(?-i:"];

/// A class of the grammar.
#[derive(Debug, Clone)]
enum Class {
    /// `[...]`, or `[^...]` when negated, over these scalars.
    Set { members: Vec<char>, negated: bool },
    /// A class from [`NAMED_CLASSES`].
    Named(&'static str, &'static [char]),
}

/// A regex in the grammar, with the choices that sample one string it
/// matches. The matcher, not the sample, decides what matches.
#[derive(Debug, Clone)]
enum Node {
    /// Scalars, each with the pick of its variant under `(?i)`.
    Literal(Vec<(char, sample::Index)>),
    /// A class and the pick of the scalar to sample.
    Class(Class, sample::Index),
    Look(&'static str),
    Repeat {
        sub: Box<Node>,
        min: u32,
        max: Option<u32>,
        lazy: bool,
        count: sample::Index,
    },
    Concat(Vec<Node>),
    Alternation(Vec<Node>, sample::Index),
    Group(Box<Node>, &'static str),
}

impl Node {
    fn render(&self, out: &mut String) {
        match self {
            Self::Literal(chars) => chars
                .iter()
                .for_each(|(c, _)| out.push_str(&regex_syntax::escape(&c.to_string()))),
            Self::Class(Class::Set { members, negated }, _) => {
                out.push_str(if *negated { "[^" } else { "[" });
                members
                    .iter()
                    .for_each(|c| out.push_str(&regex_syntax::escape(&c.to_string())));
                out.push(']');
            }
            Self::Class(Class::Named(text, _), _) | Self::Look(text) => out.push_str(text),
            Self::Repeat {
                sub,
                min,
                max,
                lazy,
                ..
            } => {
                out.push_str("(?:");
                sub.render(out);
                out.push(')');
                out.push_str(&match (*min, *max) {
                    (0, Some(1)) => "?".to_owned(),
                    (0, None) => "*".to_owned(),
                    (1, None) => "+".to_owned(),
                    (min, None) => format!("{{{min},}}"),
                    (min, Some(max)) if min == max => format!("{{{min}}}"),
                    (min, Some(max)) => format!("{{{min},{max}}}"),
                });
                if *lazy {
                    out.push('?');
                }
            }
            Self::Concat(subs) => subs.iter().for_each(|sub| sub.render(out)),
            Self::Alternation(branches, _) => {
                out.push_str("(?:");
                for (index, branch) in branches.iter().enumerate() {
                    if index > 0 {
                        out.push('|');
                    }
                    branch.render(out);
                }
                out.push(')');
            }
            Self::Group(sub, open) => {
                out.push_str(open);
                sub.render(out);
                out.push(')');
            }
        }
    }

    /// Append one string the node is meant to match, picking case variants
    /// from [`CASE_ORBITS`] under `(?i)`.
    fn sample(&self, case_insensitive: bool, out: &mut String) {
        let variant = |c: char, pick: &sample::Index| {
            CASE_ORBITS
                .iter()
                .find(|orbit| case_insensitive && orbit.contains(&c))
                .map_or(c, |orbit| *pick.get(orbit))
        };
        match self {
            Self::Literal(chars) => out.extend(chars.iter().map(|(c, pick)| variant(*c, pick))),
            Self::Class(
                Class::Set {
                    members,
                    negated: false,
                },
                pick,
            ) => out.push(variant(*pick.get(members), pick)),
            Self::Class(
                Class::Set {
                    members,
                    negated: true,
                },
                pick,
            ) => {
                let outside = ALPHABET
                    .iter()
                    .filter(|c| !members.contains(c))
                    .collect::<Vec<_>>();
                out.push(
                    outside
                        .get(pick.index(outside.len().max(1)))
                        .map_or('x', |c| **c),
                );
            }
            Self::Class(Class::Named(_, members), pick) => {
                out.push(variant(*pick.get(members), pick));
            }
            Self::Look(_) => {}
            Self::Repeat {
                sub,
                min,
                max,
                count,
                ..
            } => {
                let most = max.unwrap_or(min + 3).min(min + 3);
                let times = min + count.index((most - min + 1) as usize) as u32;
                (0..times).for_each(|_| sub.sample(case_insensitive, out));
            }
            Self::Concat(subs) => subs
                .iter()
                .for_each(|sub| sub.sample(case_insensitive, out)),
            Self::Alternation(branches, pick) => pick.get(branches).sample(case_insensitive, out),
            Self::Group(sub, open) => sub.sample(
                match *open {
                    "(?i:" => true,
                    "(?-i:" => false,
                    _ => case_insensitive,
                },
                out,
            ),
        }
    }
}

fn nodes() -> impl Strategy<Value = Node> {
    let class = prop_oneof![
        (
            prop::collection::vec(sample::select(ALPHABET), 1..4),
            any::<bool>()
        )
            .prop_map(|(members, negated)| Class::Set { members, negated }),
        sample::select(NAMED_CLASSES).prop_map(|(text, members)| Class::Named(text, members)),
    ];
    let repetition = prop_oneof![
        Just((0, Some(1))),
        Just((0, None)),
        Just((1, None)),
        (0..5u32).prop_map(|n| (n, Some(n))),
        (0..4u32).prop_map(|n| (n, None)),
        (0..4u32, 1..4u32).prop_map(|(n, extra)| (n, Some(n + extra))),
    ];
    let leaf = prop_oneof![
        4 => prop::collection::vec((sample::select(ALPHABET), any::<sample::Index>()), 1..6)
            .prop_map(Node::Literal),
        3 => (class, any::<sample::Index>()).prop_map(|(class, pick)| Node::Class(class, pick)),
        1 => sample::select(LOOKS).prop_map(Node::Look),
    ];
    leaf.prop_recursive(5, 48, 5, move |inner| {
        prop_oneof![
            3 => prop::collection::vec(inner.clone(), 2..6).prop_map(Node::Concat),
            2 => (prop::collection::vec(inner.clone(), 2..4), any::<sample::Index>())
                .prop_map(|(branches, pick)| Node::Alternation(branches, pick)),
            2 => (inner.clone(), repetition.clone(), any::<bool>(), any::<sample::Index>())
                .prop_map(|(sub, (min, max), lazy, count)| Node::Repeat {
                    sub: Box::new(sub),
                    min,
                    max,
                    lazy,
                    count,
                }),
            1 => (inner, sample::select(GROUPS))
                .prop_map(|(sub, open)| Node::Group(Box::new(sub), open)),
        ]
    })
}

/// The executor's choice of rarest operands, with a random `k`: a non-empty
/// subset of the top-level `And`'s operands.
fn select(plan: &GramQuery, seed: u64) -> GramQuery {
    let GramQuery::And(operands) = plan else {
        return plan.clone();
    };
    let operands = operands.as_slice();
    let mut ranked = operands
        .iter()
        .enumerate()
        .map(|(index, operand)| {
            // An odd multiplier is a bijection, so the ranks are distinct.
            (
                (seed ^ index as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15),
                operand,
            )
        })
        .collect::<Vec<_>>();
    ranked.sort_by_key(|(rank, _)| *rank);
    let k = 1 + (seed as usize) % operands.len();
    and(ranked
        .into_iter()
        .take(k)
        .map(|(_, operand)| operand.clone())
        .collect::<Vec<_>>())
}

/// Every plan holds on the grams of `text`.
fn admits(plans: &[GramQuery], text: &str) -> TestCaseResult {
    let document = index_grams(text);
    for plan in plans {
        prop_assert!(plan.eval(&document), "{plan} rejects {text:?}");
    }
    Ok(())
}

/// `is_match(t) => plan(t)` for unanchored search (each haystack and each
/// match in it) and for full matches, for every way to finish the plan and
/// for a random selection of its operands.
fn check_regex(hir: &Hir, haystacks: &[String], seed: u64) -> TestCaseResult {
    let raw = plan::both_fields(hir);
    let finished = super::plan(hir);
    assert_normal(&finished);
    prop_assert_eq!(&finished, &cap(simplify(raw.clone()), MAX_LEAVES));
    let plans = [
        select(&finished, seed),
        finished,
        simplify(cap(raw.clone(), MAX_LEAVES)),
        raw,
    ];
    let unanchored = Matcher::compile_hir(hir).into_iter().flat_map(|matcher| {
        haystacks
            .iter()
            .filter(|haystack| matcher.is_match(haystack))
            .flat_map(|haystack| {
                let spans = matcher.scan(haystack, crate::MAX_SPANS_PER_VALUE, 64).spans;
                std::iter::once(haystack.clone()).chain(spans.into_iter().map(|span| span.text))
            })
            .collect::<Vec<_>>()
    });
    let full = Matcher::compile_full_match_hir(hir)
        .into_iter()
        .flat_map(|full| {
            haystacks
                .iter()
                .filter(|haystack| full.is_match(haystack))
                .cloned()
                .collect::<Vec<_>>()
        });
    unanchored
        .chain(full)
        .try_for_each(|text| admits(&plans, &text))
}

/// Render a node, sample it and parse it: the pattern, the sample, and the
/// HIR when the pattern parses.
fn generate(node: &Node, case_insensitive: bool) -> (String, String, Option<Hir>) {
    let (mut pattern, mut sample) = (String::new(), String::new());
    node.render(&mut pattern);
    node.sample(case_insensitive, &mut sample);
    let hir = crate::parse_pattern(Pattern {
        kind: PatternKind::Regex,
        text: &pattern,
        case_insensitive,
    })
    .ok();
    (pattern, sample, hir)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(4_096))]

    /// No false negatives for regex plans, over a grammar of case orbits,
    /// multi-script digits, `White_Space`, classes, repetition, alternation,
    /// anchors and `(?i)`.
    #[test]
    fn regex_plans_admit_every_match(
        node in nodes(),
        case_insensitive in any::<bool>(),
        prefix in text(ALPHABET, 0..8),
        suffix in text(ALPHABET, 0..8),
        noise in text(ALPHABET, 0..24),
        seed in any::<u64>(),
    ) {
        let (pattern, sample, hir) = generate(&node, case_insensitive);
        let Some(hir) = hir else {
            return Ok(());
        };
        let haystacks = [
            format!("{prefix}{sample}{suffix}"),
            sample.clone(),
            noise.clone(),
            format!("{noise}{sample}"),
        ];
        check_regex(&hir, &haystacks, seed)
            .map_err(|error| TestCaseError::fail(format!("{pattern:?} (?i)={case_insensitive}: {error}")))?;
    }
}

/// The grammar's patterns parse, and their samples mostly match, so the
/// property above is rarely vacuous.
#[test]
fn the_regex_grammar_parses_and_matches_its_samples() {
    let mut runner = TestRunner::deterministic();
    let strategy = nodes();
    let (mut parsed, mut matched) = (0, 0);
    for round in 0..2_000 {
        let node = strategy.new_tree(&mut runner).expect("a node").current();
        let (_, sample, hir) = generate(&node, round % 2 == 0);
        let Some(hir) = hir else {
            continue;
        };
        parsed += 1;
        matched += usize::from(
            Matcher::compile_full_match_hir(&hir).is_ok_and(|full| full.is_match(&sample)),
        );
    }
    assert!(parsed >= 1_990, "{parsed} of 2000 parsed");
    assert!(matched * 10 >= parsed * 7, "{matched} of {parsed} matched");
}

/// Real patterns over texts with other scripts' digits, `White_Space` and
/// case variants, unanchored and full.
#[test]
fn real_patterns_admit_their_matches() {
    let patterns = [
        r"NCT\d{8}",
        r"(?i)nct\d{8}",
        r"ISRCTN\d{8}",
        r"ACTRN\d{14}",
        r"\d{4}-\d{6}-\d{2}",
        r"rs\d+",
        r"rs[0-9]{3,}",
        "BRCA1",
        r"c\.\d+[ACGT]>[ACGT]",
        r"c\.68_69delAG",
        r"p\.[A-Z][a-z]{2}\d+[A-Z][a-z]{2}",
        r"\d+(\.\d+)? ?mg/kg",
        r"\d+(\.\d+)? ?(mg|µg|g)/(kg|m2|day)",
        "(?i)hazard ratio",
        r"(?i)odds ratio \d",
        r"[a-z]+ase\b",
        "(?i)randomi[sz]ed",
        "95% CI",
        r"95%\sCI",
        r"(NCT|ISRCTN)\d{8}|ACTRN\d{14}",
        r#""status":\s*"(?i:error|fail(ed|ure)?)""#,
        r"(?i)\bauthoriz(e|ation)\b",
    ];
    let texts = [
        "registered NCT\u{660}\u{661}\u{662}\u{663}\u{664}\u{665}\u{666}\u{667} and nCt01234567.",
        "ISRCTN\u{FF11}\u{FF12}\u{FF13}\u{FF14}\u{FF15}\u{FF16}\u{FF17}\u{FF18}; I\u{17F}RCTN12345678",
        "ACTRN12612000123456 and EudraCT 2014-001234-56",
        "rs\u{663}\u{664}\u{665} rs12345 BRCA1 c.68_69delAG c.1234A>G p.Glu23fs p.Arg97Gly",
        "0.5mg/kg, 12.25 mg/kg, 3 \u{B5}g/m2 and 10 g/day",
        "HAZARD RATIO 0.7; Odds Ratio \u{663}.1; phosphatase\u{A0}kinase",
        "RANDOMISED and randomized trials (95%\u{2003}CI 1.2-3.4) and 95% CI",
        "{\"status\":\t\"FAILURE\", \"auth\": \"AuThOrIzAtIoN\"} \"status\": \"Error\"",
    ];
    for pattern in patterns {
        let hir = crate::parse_pattern(Pattern {
            kind: PatternKind::Regex,
            text: pattern,
            case_insensitive: false,
        })
        .expect("valid pattern");
        let haystacks = texts.map(str::to_owned);
        let matched = Matcher::compile_hir(&hir)
            .expect("compiles")
            .scan(&texts.concat(), 16, 64)
            .count;
        assert!(matched > 0, "{pattern} matches none of the texts");
        check_regex(&hir, &haystacks, 7).unwrap_or_else(|error| panic!("{pattern}: {error}"));
    }
}
