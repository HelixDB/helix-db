//! The one regex matcher shared by the grep step, `Predicate::Matches` and
//! Cypher's `=~`.
//!
//! A pattern is parsed once with `regex-syntax`, checked, and the verifier is
//! built from that same HIR, so the validator and the executor cannot disagree
//! about what a pattern means.
//!
//! Dialect: Rust regex syntax (RE2 class: linear time, no look-around, no
//! backreferences), Unicode-aware by default. `case_insensitive` is `(?i)`,
//! which is Unicode simple case folding. Text is matched exactly, with no
//! normalization.
//!
//! Contract:
//!
//! - [`Matcher::compile`] searches unanchored and rejects patterns that can
//!   match the empty string, because such a pattern matches every value and its
//!   spans are meaningless.
//! - [`Matcher::compile_full_match`] matches the whole value (`\A(?:p)\z`, the
//!   openCypher `=~` semantics) and allows the empty pattern. A start-anchored
//!   regex has no prefilter, so its lazy DFA would read every value in full;
//!   the longest literal every match must contain is checked with `memmem`
//!   first, so a value without it is rejected at memchr speed.
//! - Both reject pattern text over [`MAX_PATTERN_BYTES`], nesting deeper than
//!   [`MAX_NEST_DEPTH`], a compiled NFA over [`MAX_COMPILED_BYTES`] and syntax
//!   errors with [`GrepError::InvalidPattern`].
//! - [`Matcher::scan`] enumerates leftmost-first, non-overlapping matches and
//!   reports half-open offsets in Unicode code points.
//! - [`parse_pattern`] is the one parse: [`Matcher::compile_hir`],
//!   [`Matcher::compile_full_match_hir`] and the substring index's
//!   [`gram::plan`] all read the HIR it returns, so the verifier and the gram
//!   plan cannot disagree about a pattern.
//!
//! ```
//! use helix_grep::{Matcher, Pattern, PatternKind};
//!
//! let matcher = Matcher::compile(Pattern {
//!     kind: PatternKind::Regex,
//!     text: r"NCT\d{8}",
//!     case_insensitive: false,
//! })
//! .unwrap();
//! let scan = matcher.scan("µ trial NCT01234567 and NCT07654321", 1, 10);
//!
//! assert_eq!(scan.count, 2);
//! assert_eq!(scan.spans.len(), 1);
//! assert_eq!((scan.spans[0].start, scan.spans[0].end), (8, 19));
//! assert_eq!(scan.spans[0].text, "NCT01234567");
//! ```

#![deny(unsafe_code)]

pub mod gram;

use regex_automata::meta;
use regex_syntax::hir;

pub use regex_syntax::hir::Hir;

/// Longest accepted pattern text, in bytes of the raw text.
pub const MAX_PATTERN_BYTES: usize = 4 * 1024;
/// Deepest accepted nesting of groups, repetitions and classes.
pub const MAX_NEST_DEPTH: u32 = 64;
/// Largest accepted compiled NFA, in bytes.
pub const MAX_COMPILED_BYTES: usize = 1024 * 1024;
/// Matches reported with offsets for one value.
pub const MAX_SPANS_PER_VALUE: usize = 16;
/// Matches counted for one value; the count saturates here. Leftmost-first
/// iteration can rescan the rest of the value for every match, so it must stop
/// at a fixed count to stay bounded.
pub const MAX_COUNT_PER_VALUE: usize = 10_000;

/// How the pattern text is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PatternKind {
    /// Exact substring: regex metacharacters have no meaning.
    Literal,
    /// Rust regex syntax.
    Regex,
}

/// One pattern to compile.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Pattern<'a> {
    /// How `text` is read.
    pub kind: PatternKind,
    /// The pattern text.
    pub text: &'a str,
    /// Unicode simple case folding, as `(?i)`.
    pub case_insensitive: bool,
}

/// Why a pattern was rejected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GrepError {
    /// The pattern is malformed, too large, or (for search) can match the
    /// empty string. The message says which.
    InvalidPattern(String),
}

impl std::fmt::Display for GrepError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidPattern(message) => write!(formatter, "invalid grep pattern: {message}"),
        }
    }
}

impl std::error::Error for GrepError {}

/// One match in a value. `start..end` is half-open, in Unicode code points
/// from the start of the value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Span {
    /// First code point of the match.
    pub start: u64,
    /// One past the last code point of the match.
    pub end: u64,
    /// The matched text, exactly.
    pub text: String,
}

/// The matches found in one value.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Scan {
    /// Matches counted, saturating at the `max_count` passed to
    /// [`Matcher::scan`].
    pub count: u64,
    /// The first `max_spans` matches, in order.
    pub spans: Vec<Span>,
}

/// A compiled, validated pattern. Cheap to share across threads.
#[derive(Debug, Clone)]
pub struct Matcher {
    regex: meta::Regex,
    /// A literal every match contains, checked before `regex` runs. Only full
    /// matches carry one: unanchored search already has the meta regex's
    /// prefilters.
    required: Option<memchr::memmem::Finder<'static>>,
}

impl Matcher {
    /// Compile a pattern for unanchored search.
    ///
    /// Rejects patterns that can match the empty string (`a*`, `^`, `\b`,
    /// `(?:)`, the empty literal) as well as the limits in the crate docs.
    ///
    /// ```
    /// use helix_grep::{GrepError, Matcher, Pattern, PatternKind};
    ///
    /// let empty = Matcher::compile(Pattern {
    ///     kind: PatternKind::Regex,
    ///     text: "a*",
    ///     case_insensitive: false,
    /// });
    /// assert!(matches!(empty, Err(GrepError::InvalidPattern(_))));
    /// ```
    pub fn compile(pattern: Pattern<'_>) -> Result<Self, GrepError> {
        Self::compile_hir(&parse_pattern(pattern)?)
    }

    /// [`Matcher::compile`] from an already parsed pattern.
    ///
    /// ```
    /// use helix_grep::{Matcher, Pattern, PatternKind};
    ///
    /// let hir = helix_grep::parse_pattern(Pattern {
    ///     kind: PatternKind::Regex,
    ///     text: r"NCT\d{8}",
    ///     case_insensitive: false,
    /// })
    /// .unwrap();
    /// assert!(Matcher::compile_hir(&hir).unwrap().is_match("id NCT01234567"));
    /// ```
    pub fn compile_hir(hir: &Hir) -> Result<Self, GrepError> {
        let Some(minimum) = hir.properties().minimum_len() else {
            // No match is possible (an empty class): valid, it keeps nothing.
            return build(hir, None);
        };
        if minimum == 0 {
            return Err(GrepError::InvalidPattern(
                "pattern can match the empty string".to_owned(),
            ));
        }
        build(hir, None)
    }

    /// Compile a pattern that must match the whole value, as openCypher's
    /// `value =~ pattern`. The empty pattern is allowed and matches only `""`.
    ///
    /// ```
    /// use helix_grep::{Matcher, Pattern, PatternKind};
    ///
    /// let matcher = Matcher::compile_full_match(Pattern {
    ///     kind: PatternKind::Regex,
    ///     text: "a|ab",
    ///     case_insensitive: false,
    /// })
    /// .unwrap();
    /// assert!(matcher.is_match("ab"));
    /// assert!(!matcher.is_match("abc"));
    /// ```
    pub fn compile_full_match(pattern: Pattern<'_>) -> Result<Self, GrepError> {
        Self::compile_full_match_hir(&parse_pattern(pattern)?)
    }

    /// [`Matcher::compile_full_match`] from an already parsed pattern.
    ///
    /// ```
    /// use helix_grep::{Matcher, Pattern, PatternKind};
    ///
    /// let hir = helix_grep::parse_pattern(Pattern {
    ///     kind: PatternKind::Regex,
    ///     text: "a|ab",
    ///     case_insensitive: false,
    /// })
    /// .unwrap();
    /// let matcher = Matcher::compile_full_match_hir(&hir).unwrap();
    /// assert!(matcher.is_match("ab"));
    /// assert!(!matcher.is_match("abc"));
    /// ```
    pub fn compile_full_match_hir(hir: &Hir) -> Result<Self, GrepError> {
        // The longest literal among the pattern's top-level concatenation (or
        // the pattern itself, when it is one) occurs in every match. An HIR
        // literal is exact bytes whatever the flags: `(?i)` turns letters into
        // classes, never into literals.
        let required = match hir.kind() {
            hir::HirKind::Concat(children) => children.as_slice(),
            hir::HirKind::Empty
            | hir::HirKind::Literal(_)
            | hir::HirKind::Class(_)
            | hir::HirKind::Look(_)
            | hir::HirKind::Repetition(_)
            | hir::HirKind::Capture(_)
            | hir::HirKind::Alternation(_) => std::slice::from_ref(hir),
        }
        .iter()
        .filter_map(|child| {
            let hir::HirKind::Literal(hir::Literal(bytes)) = child.kind() else {
                return None;
            };
            Some(bytes)
        })
        .max_by_key(|bytes| bytes.len())
        .map(|bytes| memchr::memmem::Finder::new(bytes).into_owned());
        // Anchoring wraps the parsed HIR, not the text, so a pattern such as
        // `a)|(b` or a `(?x)` trailing comment cannot escape the anchors.
        let anchored = Hir::concat(vec![
            Hir::look(hir::Look::Start),
            hir.clone(),
            Hir::look(hir::Look::End),
        ]);
        build(&anchored, required)
    }

    /// Whether `haystack` contains the required literal, if there is one.
    fn has_required(&self, haystack: &str) -> bool {
        self.required
            .as_ref()
            .is_none_or(|required| required.find(haystack.as_bytes()).is_some())
    }

    /// Whether the value contains at least one match.
    pub fn is_match(&self, haystack: &str) -> bool {
        self.has_required(haystack) && self.regex.is_match(haystack)
    }

    /// Count matches up to `max_count` and report the first `max_spans` with
    /// code-point offsets. Offsets are converted in one forward pass, so the
    /// conversion is linear in the value however many spans are kept.
    pub fn scan(&self, haystack: &str, max_spans: usize, max_count: usize) -> Scan {
        match self.scan_checked(haystack, max_spans, max_count, || {
            Ok::<_, std::convert::Infallible>(())
        }) {
            Ok(scan) => scan,
            Err(never) => match never {},
        }
    }

    /// [`Matcher::scan`], calling `check` before each search for the next
    /// match and stopping with its error. One search can rescan the rest of
    /// the value, so a caller that may be cancelled checks between them.
    ///
    /// ```
    /// use helix_grep::{Matcher, Pattern, PatternKind};
    ///
    /// let matcher = Matcher::compile(Pattern {
    ///     kind: PatternKind::Literal,
    ///     text: "a",
    ///     case_insensitive: false,
    /// })
    /// .unwrap();
    /// let mut checks = 0;
    /// let stopped = matcher.scan_checked("aaaa", 16, 100, || {
    ///     checks += 1;
    ///     if checks > 2 { Err("cancelled") } else { Ok(()) }
    /// });
    /// assert_eq!(stopped, Err("cancelled"));
    /// assert_eq!(matcher.scan_checked("aaaa", 16, 100, || Ok::<_, ()>(())).unwrap().count, 4);
    /// ```
    pub fn scan_checked<E>(
        &self,
        haystack: &str,
        max_spans: usize,
        max_count: usize,
        mut check: impl FnMut() -> Result<(), E>,
    ) -> Result<Scan, E> {
        let mut scan = Scan::default();
        if !self.has_required(haystack) {
            return Ok(scan);
        }
        // The byte and code-point position of the last converted boundary.
        let mut byte = 0usize;
        let mut codepoint = 0u64;
        let mut found_all = self.regex.find_iter(haystack).take(max_count);
        loop {
            check()?;
            let Some(found) = found_all.next() else {
                break;
            };
            scan.count += 1;
            if scan.spans.len() >= max_spans {
                continue;
            }
            // UTF-8 mode HIR only matches whole scalar values, so both ends
            // are char boundaries.
            let text = &haystack[found.range()];
            codepoint += haystack[byte..found.start()].chars().count() as u64;
            let start = codepoint;
            codepoint += text.chars().count() as u64;
            byte = found.end();
            scan.spans.push(Span {
                start,
                end: codepoint,
                text: text.to_owned(),
            });
        }
        Ok(scan)
    }
}

/// Parse pattern text into HIR under the shared limits: the one parse the
/// verifier ([`Matcher::compile_hir`], [`Matcher::compile_full_match_hir`])
/// and the gram planner ([`gram::plan`]) read.
///
/// Rejects pattern text over [`MAX_PATTERN_BYTES`], nesting deeper than
/// [`MAX_NEST_DEPTH`] and syntax errors. A literal is escaped first, and
/// `case_insensitive` is `(?i)`, so the HIR spells out every case variant.
///
/// ```
/// use helix_grep::{GrepError, Pattern, PatternKind};
///
/// let hir = helix_grep::parse_pattern(Pattern {
///     kind: PatternKind::Literal,
///     text: "a+b",
///     case_insensitive: false,
/// })
/// .unwrap();
/// assert_eq!(hir.properties().minimum_len(), Some(3));
/// assert!(matches!(
///     helix_grep::parse_pattern(Pattern {
///         kind: PatternKind::Regex,
///         text: "(",
///         case_insensitive: false,
///     }),
///     Err(GrepError::InvalidPattern(_))
/// ));
/// ```
pub fn parse_pattern(pattern: Pattern<'_>) -> Result<Hir, GrepError> {
    if pattern.text.len() > MAX_PATTERN_BYTES {
        return Err(GrepError::InvalidPattern(format!(
            "pattern is {} bytes, over the {MAX_PATTERN_BYTES}-byte limit",
            pattern.text.len()
        )));
    }
    let escaped;
    let source = match pattern.kind {
        PatternKind::Literal => {
            escaped = regex_syntax::escape(pattern.text);
            escaped.as_str()
        }
        PatternKind::Regex => pattern.text,
    };
    regex_syntax::ParserBuilder::new()
        .nest_limit(MAX_NEST_DEPTH)
        .case_insensitive(pattern.case_insensitive)
        .build()
        .parse(source)
        .map_err(|error| GrepError::InvalidPattern(error.to_string()))
}

fn build(
    hir: &Hir,
    required: Option<memchr::memmem::Finder<'static>>,
) -> Result<Matcher, GrepError> {
    meta::Builder::new()
        .configure(meta::Config::new().nfa_size_limit(Some(MAX_COMPILED_BYTES)))
        .build_from_hir(hir)
        .map(|regex| Matcher { regex, required })
        .map_err(|error| {
            // The builder's own message is only "error building NFA".
            GrepError::InvalidPattern(match error.size_limit() {
                Some(limit) => format!(
                    "pattern compiles to more than the {limit}-byte limit; Unicode classes \
                     such as \\w are large, so prefer an ASCII class such as [A-Za-z0-9_] \
                     or (?-u:\\w), or a smaller repetition count"
                ),
                None => error.to_string(),
            })
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn regex(text: &str) -> Matcher {
        Matcher::compile(Pattern {
            kind: PatternKind::Regex,
            text,
            case_insensitive: false,
        })
        .expect("valid pattern")
    }

    fn compile(
        kind: PatternKind,
        text: &str,
        case_insensitive: bool,
    ) -> Result<Matcher, GrepError> {
        Matcher::compile(Pattern {
            kind,
            text,
            case_insensitive,
        })
    }

    fn offsets(scan: &Scan) -> Vec<(u64, u64, &str)> {
        scan.spans
            .iter()
            .map(|span| (span.start, span.end, span.text.as_str()))
            .collect()
    }

    #[test]
    fn ascii_offsets_and_count() {
        let scan = regex(r"\d+").scan("a1 bb22 ccc333", 16, 100);
        assert_eq!(scan.count, 3);
        assert_eq!(
            offsets(&scan),
            vec![(1, 2, "1"), (5, 7, "22"), (11, 14, "333")]
        );
    }

    #[test]
    fn multi_byte_offsets_are_code_points() {
        // é is 2 bytes, 日本 are 3 bytes each, 😀 is 4 bytes.
        let haystack = "é日本x😀x";
        let scan = regex("x").scan(haystack, 16, 100);
        assert_eq!(offsets(&scan), vec![(3, 4, "x"), (5, 6, "x")]);

        let scan = regex("日本").scan(haystack, 16, 100);
        assert_eq!(offsets(&scan), vec![(1, 3, "日本")]);

        let scan = regex("😀").scan(haystack, 16, 100);
        assert_eq!(offsets(&scan), vec![(4, 5, "😀")]);
    }

    #[test]
    fn combining_marks_count_as_separate_code_points() {
        // "e\u{301}" is one grapheme but two code points.
        let haystack = "cafe\u{301} cafe\u{301}";
        let scan = regex("e\u{301}").scan(haystack, 16, 100);
        assert_eq!(
            offsets(&scan),
            vec![(3, 5, "e\u{301}"), (9, 11, "e\u{301}")]
        );
        // `.` is one scalar value, so it does not swallow the combining mark.
        let scan = regex("caf.").scan(haystack, 16, 100);
        assert_eq!(offsets(&scan), vec![(0, 4, "cafe"), (6, 10, "cafe")]);
    }

    #[test]
    fn offsets_after_the_span_cap_still_count() {
        let haystack = "😀a😀a😀a";
        let scan = regex("a").scan(haystack, 2, 100);
        assert_eq!(scan.count, 3);
        assert_eq!(offsets(&scan), vec![(1, 2, "a"), (3, 4, "a")]);
    }

    #[test]
    fn offsets_match_char_indices_for_mixed_text() {
        let haystack = "Ünïcødé 𝔘𝔫𝔦 BRCA1 c.68_69delAG ﬁ BRCA2";
        let scan = regex(r"BRCA\d|c\.\d+_\d+del[ACGT]+").scan(haystack, 16, 100);
        let chars = haystack.chars().collect::<Vec<_>>();
        for span in &scan.spans {
            let text = chars[span.start as usize..span.end as usize]
                .iter()
                .collect::<String>();
            assert_eq!(text, span.text);
        }
        assert_eq!(scan.count, 3);
    }

    #[test]
    fn case_insensitive_uses_unicode_simple_folding() {
        let kelvin = compile(PatternKind::Literal, "k", true).unwrap();
        assert!(kelvin.is_match("\u{212A}"));
        assert!(kelvin.is_match("K"));

        let sigma = compile(PatternKind::Literal, "σ", true).unwrap();
        assert!(sigma.is_match("Σ"));
        assert!(sigma.is_match("ς"));

        let long_s = compile(PatternKind::Regex, "s", true).unwrap();
        assert!(long_s.is_match("ſ"));

        let greek = compile(PatternKind::Regex, "ΑΒΓ", true).unwrap();
        let scan = greek.scan("xαβγ", 16, 100);
        assert_eq!(offsets(&scan), vec![(1, 4, "αβγ")]);

        let sensitive = compile(PatternKind::Literal, "brca1", false).unwrap();
        assert!(!sensitive.is_match("BRCA1"));
        let insensitive = compile(PatternKind::Literal, "brca1", true).unwrap();
        assert!(insensitive.is_match("BRCA1"));
    }

    #[test]
    fn inline_flags_are_honoured() {
        let matcher = regex("(?i)brca");
        assert!(matcher.is_match("BRCA"));
        let matcher = regex("(?m)^b");
        assert_eq!(matcher.scan("a\nb\nb", 16, 100).count, 2);
    }

    #[test]
    fn literal_escapes_metacharacters() {
        let matcher = compile(PatternKind::Literal, "c.68_69delAG (p.Glu23fs)", false).unwrap();
        assert!(matcher.is_match("variant c.68_69delAG (p.Glu23fs) found"));
        assert!(!matcher.is_match("variant cX68_69delAG (p.Glu23fs) found"));

        let matcher = compile(PatternKind::Literal, r"a+b*[c]\d$^|", false).unwrap();
        assert!(matcher.is_match(r"xa+b*[c]\d$^|y"));
        assert!(!matcher.is_match("aab"));

        let matcher = compile(PatternKind::Literal, "5 mg/kg", false).unwrap();
        assert!(matcher.is_match("dose 5 mg/kg daily"));
    }

    #[test]
    fn empty_matching_patterns_are_rejected_for_search() {
        for (kind, text) in [
            (PatternKind::Regex, "a*"),
            (PatternKind::Regex, "^"),
            (PatternKind::Regex, "$"),
            (PatternKind::Regex, r"\b"),
            (PatternKind::Regex, "(?:)"),
            (PatternKind::Regex, ""),
            (PatternKind::Regex, "a?"),
            (PatternKind::Regex, "x|"),
            (PatternKind::Literal, ""),
        ] {
            let error = compile(kind, text, false).expect_err(text);
            let GrepError::InvalidPattern(message) = error;
            assert!(message.contains("empty string"), "{text}: {message}");
        }
    }

    #[test]
    fn never_matching_patterns_compile_and_match_nothing() {
        let matcher = regex(r"[^\s\S]");
        assert!(!matcher.is_match("anything at all"));
        assert_eq!(matcher.scan("anything", 16, 100), Scan::default());
    }

    #[test]
    fn syntax_errors_are_invalid_patterns() {
        for text in [
            "(",
            "a{2,1}",
            "[z-a]",
            r"\p{NotAClass}",
            "(?<n>a)\\k<n>",
            "a)|(b",
        ] {
            let error = compile(PatternKind::Regex, text, false).expect_err(text);
            assert!(matches!(error, GrepError::InvalidPattern(_)));
        }
        // Look-around is outside the dialect.
        assert!(compile(PatternKind::Regex, "a(?=b)", false).is_err());
    }

    #[test]
    fn pattern_text_limit_is_on_raw_bytes() {
        let at_limit = "a".repeat(MAX_PATTERN_BYTES);
        assert!(compile(PatternKind::Literal, &at_limit, false).is_ok());
        let over = "a".repeat(MAX_PATTERN_BYTES + 1);
        let error = compile(PatternKind::Literal, &over, false).unwrap_err();
        assert!(error.to_string().contains("4096-byte limit"), "{error}");
        assert!(Matcher::compile_full_match(Pattern {
            kind: PatternKind::Regex,
            text: &over,
            case_insensitive: false,
        })
        .is_err());
    }

    #[test]
    fn nesting_and_compiled_size_are_limited() {
        let deep = format!("{}a{}", "(".repeat(70), ")".repeat(70));
        assert!(compile(PatternKind::Regex, &deep, false).is_err());
        let shallow = format!("{}a{}", "(".repeat(10), ")".repeat(10));
        assert!(compile(PatternKind::Regex, &shallow, false).is_ok());

        let huge = r"\w{1000}\w{1000}\w{1000}";
        let error = compile(PatternKind::Regex, huge, false).unwrap_err();
        assert!(matches!(error, GrepError::InvalidPattern(_)));
        // Unicode `\w` is large: a short bounded repetition already exceeds
        // the limit, and the message says why. The ASCII class does not.
        let error = compile(PatternKind::Regex, r"\w{25}", false).unwrap_err();
        assert!(error.to_string().contains("1048576-byte limit"), "{error}");
        assert!(compile(PatternKind::Regex, r"(?-u:\w){25}", false).is_ok());
        assert!(compile(PatternKind::Regex, r"\w{20}", false).is_ok());
    }

    #[test]
    fn count_saturates_at_max_count() {
        let haystack = "a".repeat(1_000);
        let scan = regex("a").scan(&haystack, 4, 10);
        assert_eq!(scan.count, 10);
        assert_eq!(scan.spans.len(), 4);
        let scan = regex("a").scan(&haystack, 4, MAX_COUNT_PER_VALUE);
        assert_eq!(scan.count, 1_000);
    }

    #[test]
    fn pathological_rescans_are_bounded_by_max_count() {
        // Every match of `a` first scans to the end for the preferred
        // `[a-z]*b` branch, so each iteration is linear in the value. The
        // count cap bounds the iterations.
        let haystack = "a".repeat(20_000);
        let scan = regex("[a-z]*b|a").scan(&haystack, MAX_SPANS_PER_VALUE, 100);
        assert_eq!(scan.count, 100);
        assert_eq!(scan.spans.len(), MAX_SPANS_PER_VALUE);
        assert_eq!(offsets(&scan)[15], (15, 16, "a"));
    }

    #[test]
    fn a_checked_scan_checks_before_every_search_and_stops_on_error() {
        // Each search for `[a-z]*b|a` rescans the rest of the value.
        let haystack = "a".repeat(1_000);
        let matcher = regex("[a-z]*b|a");
        let mut checks = 0;
        let scan = matcher
            .scan_checked(&haystack, MAX_SPANS_PER_VALUE, 100, || {
                checks += 1;
                Ok::<_, ()>(())
            })
            .unwrap();
        assert_eq!((scan.count, checks), (100, 101));
        let mut checks = 0;
        let stopped = matcher.scan_checked(&haystack, MAX_SPANS_PER_VALUE, 100, || {
            checks += 1;
            if checks == 3 {
                Err("cancelled")
            } else {
                Ok(())
            }
        });
        assert_eq!((stopped, checks), (Err("cancelled"), 3));
        // A value without a match is searched once.
        let mut checks = 0;
        let scan = regex("needle")
            .scan_checked("haystack", 16, 100, || {
                checks += 1;
                Ok::<_, ()>(())
            })
            .unwrap();
        assert_eq!((scan, checks), (Scan::default(), 1));
    }

    #[test]
    fn matches_are_leftmost_first_and_non_overlapping() {
        let scan = regex("aa").scan("aaaaa", 16, 100);
        assert_eq!(offsets(&scan), vec![(0, 2, "aa"), (2, 4, "aa")]);
        let scan = regex("a|ab").scan("ab", 16, 100);
        assert_eq!(offsets(&scan), vec![(0, 1, "a")]);
    }

    #[test]
    fn full_match_anchors_the_whole_value() {
        let full = |text: &str| {
            Matcher::compile_full_match(Pattern {
                kind: PatternKind::Regex,
                text,
                case_insensitive: false,
            })
            .expect("valid pattern")
        };
        assert!(full("a.c").is_match("abc"));
        assert!(!full("a.c").is_match("xabc"));
        assert!(!full("a.c").is_match("abcx"));
        assert!(full("a|ab").is_match("ab"));
        assert!(full("").is_match(""));
        assert!(!full("").is_match("a"));
        assert!(full("a*").is_match(""));
        assert!(full("(?m)^a$").is_match("a"));
        assert!(!full("(?m)^a$").is_match("a\na"));
        // A `(?x)` comment cannot swallow the anchors.
        assert!(full("(?x)a b # comment").is_match("ab"));
        assert!(!full("(?x)a b # comment").is_match("abc"));
        // An unbalanced pattern stays invalid instead of escaping the group.
        assert!(Matcher::compile_full_match(Pattern {
            kind: PatternKind::Regex,
            text: "a)|(b",
            case_insensitive: false,
        })
        .is_err());

        let insensitive = Matcher::compile_full_match(Pattern {
            kind: PatternKind::Literal,
            text: "A.B",
            case_insensitive: true,
        })
        .unwrap();
        assert!(insensitive.is_match("a.b"));
        assert!(!insensitive.is_match("axb"));
    }

    #[test]
    fn full_match_checks_the_longest_required_literal_first() {
        let full = |text: &str, case_insensitive: bool| {
            Matcher::compile_full_match(Pattern {
                kind: PatternKind::Regex,
                text,
                case_insensitive,
            })
            .expect("valid pattern")
        };
        let required = |matcher: &Matcher| {
            matcher
                .required
                .as_ref()
                .map(|finder| finder.needle().to_vec())
        };

        let contains = full(".*authoriz.*", false);
        assert_eq!(required(&contains), Some(b"authoriz".to_vec()));
        assert!(contains.is_match(r#"{"authorizer":"TOKEN"}"#));
        assert!(!contains.is_match(r#"{"customAuthorizerArn":"x"}"#));
        // The literal alone is not enough: the regex still decides.
        assert!(!contains.is_match("authoriz\n"));
        assert_eq!(contains.scan("x authoriz", 16, 100).count, 1);
        assert_eq!(contains.scan("x Authoriz", 16, 100).count, 0);

        assert_eq!(
            required(&full(r"ab\d+wxyz.*c", false)),
            Some(b"wxyz".to_vec())
        );
        assert_eq!(required(&full("exact", false)), Some(b"exact".to_vec()));
        // Patterns without a top-level literal run the regex alone.
        assert_eq!(required(&full(r"\d+|x", false)), None);
        assert_eq!(required(&full("", false)), None);

        // Case folding turns letters into classes, never into a literal that
        // would reject other cases; case-invariant runs may still be required.
        let folded = full(".*XV81KQ.*", true);
        assert_ne!(required(&folded), Some(b"XV81KQ".to_vec()));
        assert!(folded.is_match("svc-xv81kq@corp.example"));
        assert!(!folded.is_match("svc-xv82kq@corp.example"));
        let inline = full("(?i).*Authoriz.*", false);
        assert!(inline.is_match("AUTHORIZATION REVIEW"));
        assert!(inline.is_match("customAuthorizerArn"));
    }

    #[test]
    fn invalid_utf8_byte_classes_are_rejected() {
        assert!(compile(PatternKind::Regex, r"(?-u:\xFF)", false).is_err());
    }
}
