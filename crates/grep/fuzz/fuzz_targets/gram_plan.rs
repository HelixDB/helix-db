//! `is_match(text) => plan.eval(index_grams(text))` for regex and literal
//! gram plans. See the README.

#![no_main]

use helix_grep::gram::{self, GramQuery};
use helix_grep::{Hir, Matcher, Pattern, PatternKind};
use libfuzzer_sys::arbitrary::{Result, Unstructured};
use libfuzzer_sys::fuzz_target;

/// Case orbits, digits of three scripts, `White_Space`, uncased and
/// multi-byte scalars.
const ALPHABET: &[char] = &[
    'a', 'A', 'b', 'B', 'k', 'K', '\u{212A}', 's', 'S', 'ſ', 'µ', 'μ', 'Μ', 'σ', 'ς', 'Σ', 'θ',
    'ϑ', 'Θ', 'ϴ', 'ß', 'ẞ', 'i', 'I', 'İ', 'ı', '0', '7', '\u{663}', '\u{FF13}', ' ', '\t', '\n',
    '\u{A0}', '\u{3000}', '-', '"', ':', '.', '日', '😀',
];

/// Scalars `(?i)` matches alike.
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

/// Classes and scalars each one matches.
const CLASSES: &[(&str, &[char])] = &[
    (r"\d", &['0', '7', '\u{663}', '\u{966}', '\u{FF13}']),
    (r"\s", &[' ', '\t', '\n', '\u{A0}', '\u{2003}', '\u{3000}']),
    (r"\w", &['a', 'Z', '_', 'ſ', 'é', '\u{663}']),
    (r"\D", &['a', ' ', 'ς']),
    (".", &['a', 'Σ', ' ', '7', '日']),
    ("[a-f]", &['a', 'c', 'f']),
    ("[A-Z]", &['A', 'K', 'S', 'Z']),
    ("[0-9]", &['0', '5', '9']),
    (r"[\x{660}-\x{669}]", &['\u{660}', '\u{669}']),
    ("[α-ω]", &['α', 'ς', 'σ']),
    (r"[\x{2160}-\x{216B}]", &['\u{2160}', '\u{2165}']),
    (r"[\d\s]", &['1', ' ', '\u{3000}']),
    ("(?-u:[a-c])", &['a', 'b', 'c']),
    (r"(?-u:\w)", &['a', 'Z', '5']),
    ("[ks]", &['k', 's']),
    ("[^a]", &['b', 'K', '日']),
];

const LOOKS: &[&str] = &["^", "$", r"\A", r"\z", r"\b", r"\B", "(?m:^)", "(?m:$)"];

/// Longest sample worth matching.
const MAX_SAMPLE_BYTES: usize = 4096;

fuzz_target!(|data: &[u8]| {
    let _ = run(&mut Unstructured::new(data));
});

fn run(u: &mut Unstructured) -> Result<()> {
    let case_insensitive = u.arbitrary()?;
    let (kind, pattern, sample, noise) = match u.int_in_range(0u8..=9)? {
        0 => {
            let pattern: &str = u.arbitrary()?;
            let noise: &str = u.arbitrary()?;
            (
                PatternKind::Regex,
                pattern.to_owned(),
                String::new(),
                noise.to_owned(),
            )
        }
        1 => {
            let (mut needle, mut sample) = (String::new(), String::new());
            for _ in 0..u.int_in_range(1..=12)? {
                let c = *u.choose(ALPHABET)?;
                needle.push(c);
                sample.push(variant(u, c, case_insensitive)?);
            }
            (PatternKind::Literal, needle, sample, text(u)?)
        }
        _ => {
            let (mut pattern, mut sample) = (String::new(), String::new());
            node(u, 5, case_insensitive, &mut pattern, &mut sample)?;
            (PatternKind::Regex, pattern, sample, text(u)?)
        }
    };
    // Nested repetitions multiply the sample; the matcher, not the plan, is
    // what gets slow on a long one.
    if sample.len() > MAX_SAMPLE_BYTES {
        return Ok(());
    }
    let Ok(hir) = helix_grep::parse_pattern(Pattern {
        kind,
        text: &pattern,
        case_insensitive,
    }) else {
        return Ok(());
    };
    let seed = u.arbitrary::<u64>()?;
    let haystacks = [
        format!("{}{sample}{}", text(u)?, text(u)?),
        sample.clone(),
        noise.clone(),
        format!("{noise}{sample}"),
    ];
    let mut plans = vec![gram::plan(&hir)];
    if kind == PatternKind::Literal {
        plans.push(GramQuery::literal(&pattern, case_insensitive));
    }
    check(&hir, &plans, &haystacks, seed, &pattern);
    Ok(())
}

/// Every plan holds on every text the matcher matches, unanchored (and on
/// each match span) or in full, and so does any subset of its operands.
fn check(hir: &Hir, plans: &[GramQuery], haystacks: &[String], seed: u64, pattern: &str) {
    let admits = |text: &str| {
        let document = gram::index_grams(text);
        for plan in plans {
            assert!(
                plan.eval(&document),
                "{pattern:?}: plan {plan} rejects {text:?}"
            );
            let GramQuery::And(operands) = plan else {
                continue;
            };
            // The executor intersects any non-empty subset of the operands.
            let operands = operands.as_slice();
            let k = 1 + (seed as usize) % operands.len();
            for index in 0..k {
                let operand =
                    &operands[(seed as usize).wrapping_add(index * 7919) % operands.len()];
                assert!(
                    operand.eval(&document),
                    "{pattern:?}: operand {operand} of {plan} rejects {text:?}"
                );
            }
        }
    };
    let unanchored = Matcher::compile_hir(hir).into_iter().flat_map(|matcher| {
        haystacks
            .iter()
            .filter(|haystack| matcher.is_match(haystack))
            .flat_map(|haystack| {
                let spans = matcher.scan(haystack, 16, 64).spans;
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
    unanchored.chain(full).for_each(|text| admits(&text));
}

/// Up to 24 scalars of [`ALPHABET`].
fn text(u: &mut Unstructured) -> Result<String> {
    (0..u.int_in_range(0..=24)?)
        .map(|_| u.choose(ALPHABET).copied())
        .collect()
}

/// `c`, or under `(?i)` a scalar of its case orbit.
fn variant(u: &mut Unstructured, c: char, case_insensitive: bool) -> Result<char> {
    let Some(orbit) = CASE_ORBITS
        .iter()
        .find(|orbit| case_insensitive && orbit.contains(&c))
    else {
        return Ok(c);
    };
    u.choose(orbit).copied()
}

/// Append one grammar node to `pattern` and a string it is meant to match to
/// `sample`. The matcher, not the sample, decides what matches.
fn node(
    u: &mut Unstructured,
    depth: u32,
    case_insensitive: bool,
    pattern: &mut String,
    sample: &mut String,
) -> Result<()> {
    let most = if depth == 0 { 2 } else { 6 };
    match u.int_in_range(0..=most)? {
        0 => {
            for _ in 0..u.int_in_range(1..=5)? {
                let c = *u.choose(ALPHABET)?;
                pattern.push_str(&regex_syntax_escape(c));
                sample.push(variant(u, c, case_insensitive)?);
            }
        }
        1 => {
            let (class, members) = *u.choose(CLASSES)?;
            pattern.push_str(class);
            let member = *u.choose(members)?;
            sample.push(variant(u, member, case_insensitive)?);
        }
        2 => pattern.push_str(u.choose(LOOKS)?),
        3 => {
            for _ in 0..u.int_in_range(2..=4)? {
                node(u, depth - 1, case_insensitive, pattern, sample)?;
            }
        }
        4 => {
            let branches = u.int_in_range(2u32..=3)?;
            let chosen = u.int_in_range(0..=branches - 1)?;
            pattern.push_str("(?:");
            for branch in 0..branches {
                if branch > 0 {
                    pattern.push('|');
                }
                let mut branch_sample = String::new();
                node(u, depth - 1, case_insensitive, pattern, &mut branch_sample)?;
                if branch == chosen {
                    sample.push_str(&branch_sample);
                }
            }
            pattern.push(')');
        }
        5 => {
            let (min, max): (u32, Option<u32>) = *u.choose(&[
                (0, Some(1)),
                (0, None),
                (1, None),
                (0, Some(0)),
                (2, Some(2)),
                (3, Some(3)),
                (4, Some(4)),
                (2, None),
                (4, None),
                (1, Some(3)),
                (2, Some(5)),
            ])?;
            let mut sub = String::new();
            pattern.push_str("(?:");
            node(u, depth - 1, case_insensitive, pattern, &mut sub)?;
            pattern.push(')');
            pattern.push_str(&match (min, max) {
                (0, Some(1)) => "?".to_owned(),
                (0, None) => "*".to_owned(),
                (1, None) => "+".to_owned(),
                (min, None) => format!("{{{min},}}"),
                (min, Some(max)) if min == max => format!("{{{min}}}"),
                (min, Some(max)) => format!("{{{min},{max}}}"),
            });
            if u.arbitrary()? {
                pattern.push('?');
            }
            let most = max.unwrap_or(min + 1).min(min + 1);
            for _ in 0..u.int_in_range(min..=most)? {
                sample.push_str(&sub);
            }
        }
        _ => {
            let (open, flag) = *u.choose(&[
                ("(", case_insensitive),
                ("(?:", case_insensitive),
                ("(?i:", true),
                ("(?-i:", false),
            ])?;
            pattern.push_str(open);
            node(u, depth - 1, flag, pattern, sample)?;
            pattern.push(')');
        }
    }
    Ok(())
}

/// The scalar as regex text that matches only itself.
fn regex_syntax_escape(c: char) -> String {
    let mut buffer = [0; 4];
    let text = c.encode_utf8(&mut buffer);
    if text.chars().all(|c| c.is_alphanumeric() || !c.is_ascii()) {
        return text.to_owned();
    }
    format!(r"\x{{{:X}}}", u32::from(c))
}
