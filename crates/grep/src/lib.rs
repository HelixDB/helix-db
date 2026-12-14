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
mod tests;
