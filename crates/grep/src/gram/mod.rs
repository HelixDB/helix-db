//! Character trigrams for the substring index: the frozen scheme V1 fold, gram
//! packing, the grams a document is indexed under, and the boolean gram query
//! a pattern needs.
//!
//! Contract (scheme [`Scheme::V1`], stored as byte `0x01`):
//!
//! - A document is indexed under two gram fields by [`index_grams`]: every
//!   window of three Unicode scalars of the raw text ([`GramField::Exact`]),
//!   and the same windows over [`fold_v1()`] of each scalar
//!   ([`GramField::Folded`]). Grams are distinct per document per field.
//! - A gram packs its three scalars as `a << 42 | b << 21 | c` ([`pack`]).
//! - A [`GramQuery`] built here is a necessary condition: every document whose
//!   text the pattern matches satisfies it ([`GramQuery::eval`]). It may also
//!   admit documents the pattern does not match, so the caller verifies every
//!   candidate. It never rejects one the pattern matches.
//! - [`GramQuery::literal`] plans a literal (`Contains`, a grep literal,
//!   `StartsWith`, `EndsWith`, each with or without `(?i)`) without parsing
//!   it; [`plan()`] plans any pattern from its [`crate::parse_pattern`] HIR, for
//!   unanchored search and for full matches (`=~`) alike. The grams record no
//!   position, so a prefix or suffix test plans as the literal it contains.
//! - The fold and the packing are frozen. A different fold or packing is a new
//!   scheme byte and a rebuild, never an edit of V1.
//!
//! ```
//! use helix_grep::gram::{self, GramQuery};
//!
//! let document = gram::index_grams("trial NCT01234567 registered");
//! assert!(GramQuery::literal("NCT0123", false).eval(&document));
//! assert!(GramQuery::literal("nct0123", true).eval(&document));
//! assert!(!GramQuery::literal("NCT9", false).eval(&document));
//!
//! let hir = helix_grep::parse_pattern(helix_grep::Pattern {
//!     kind: helix_grep::PatternKind::Regex,
//!     text: r"(?i)nct\d{8}",
//!     case_insensitive: false,
//! })
//! .unwrap();
//! assert!(gram::plan(&hir).eval(&document));
//! ```

mod fold_v1;
mod plan;
mod query;
mod simplify;
#[cfg(test)]
mod tests;

use std::fmt;

pub use fold_v1::fold_v1;
pub use plan::plan;
pub use query::{GramQuery, Operands};

/// The gram plan of one grep pattern: [`GramQuery::literal`] for a literal,
/// which needs no parse and plans at most [`MAX_LITERAL_SCALARS`] of it, and
/// [`plan()`] of the [`crate::parse_pattern`] HIR for a regex.
///
/// A regex the parser rejects is an error; the caller then has no plan and
/// leaves the pattern to the verifier, which reports the same error.
///
/// ```
/// use helix_grep::gram::{self, GramQuery};
/// use helix_grep::{Pattern, PatternKind};
///
/// let pattern = |kind, text| Pattern { kind, text, case_insensitive: false };
/// assert_eq!(
///     gram::plan_pattern(pattern(PatternKind::Literal, "a.c")).unwrap(),
///     GramQuery::literal("a.c", false)
/// );
/// assert_eq!(
///     gram::plan_pattern(pattern(PatternKind::Regex, r"NCT\d{8}")).unwrap().to_string(),
///     r#"AND("NCT", f"000", f"CT0", f"T00")"#
/// );
/// assert!(gram::plan_pattern(pattern(PatternKind::Regex, "(")).is_err());
/// ```
pub fn plan_pattern(pattern: crate::Pattern<'_>) -> Result<GramQuery, crate::GrepError> {
    match pattern.kind {
        crate::PatternKind::Literal => {
            Ok(GramQuery::literal(pattern.text, pattern.case_insensitive))
        }
        crate::PatternKind::Regex => crate::parse_pattern(pattern).map(|hir| plan(&hir)),
    }
}

/// Leaves a finished plan may spend on `Or` operands. Gram operands of the
/// top-level `And` are not counted: the executor looks each one up and
/// intersects only the rarest.
pub const MAX_LEAVES: usize = 64;

/// Leading scalars of a literal that [`GramQuery::literal`] plans. Every text
/// that holds a literal holds its prefix, so the prefix's plan is necessary
/// for the whole literal. The executor looks up at most a few dozen grams
/// of a conjunction anyway, and planning more would cost time and memory
/// linear in the literal: a `(?i)` window expands to every case preimage,
/// and a `Contains` text has no length limit.
pub const MAX_LITERAL_SCALARS: usize = 256;

/// Bits of one packed scalar. Every scalar value is below `1 << 21`.
const SCALAR_BITS: u32 = 21;
const SCALAR_MASK: u64 = (1 << SCALAR_BITS) - 1;

/// A frozen gram scheme: the fold, the packing and the two gram fields.
///
/// It serializes as its lowercase name (`"v1"`) in planner catalogs; the
/// stored form is [`Scheme::byte`].
///
/// ```
/// use helix_grep::gram::Scheme;
///
/// assert_eq!(Scheme::V1.byte(), 0x01);
/// assert_eq!(Scheme::from_byte(0x01), Some(Scheme::V1));
/// assert_eq!(Scheme::from_byte(0x02), None);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Scheme {
    /// [`fold_v1()`], [`pack`] and [`index_grams`].
    V1,
}

impl Scheme {
    /// The stored byte that names this scheme.
    pub const fn byte(self) -> u8 {
        match self {
            Self::V1 => 0x01,
        }
    }

    /// The scheme a stored byte names, or `None` for an unknown byte.
    pub const fn from_byte(byte: u8) -> Option<Self> {
        match byte {
            0x01 => Some(Self::V1),
            _ => None,
        }
    }
}

/// Which of a document's two gram fields a gram is looked up in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum GramField {
    /// Windows of the raw text.
    Exact,
    /// Windows of [`fold_v1()`] of each scalar.
    Folded,
}

/// One gram of one field. A folded gram always holds folded scalars, so it
/// can only name a gram that [`index_grams`] produces.
///
/// ```
/// use helix_grep::gram::{Gram, GramField};
///
/// let exact = Gram::exact(['n', 'C', '7']);
/// assert_eq!((exact.field(), exact.chars()), (GramField::Exact, ['n', 'C', '7']));
///
/// let folded = Gram::folded(['n', 'C', '7']);
/// assert_eq!((folded.field(), folded.chars()), (GramField::Folded, ['N', 'C', '0']));
/// assert_eq!(exact.to_folded(), folded);
/// assert_eq!(folded.to_string(), r#"f"NC0""#);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Gram {
    field: GramField,
    code: u64,
}

impl Gram {
    /// The exact-field gram of three raw scalars.
    pub const fn exact(chars: [char; 3]) -> Self {
        Self {
            field: GramField::Exact,
            code: pack(chars[0], chars[1], chars[2]),
        }
    }

    /// The folded-field gram of three scalars, folding each with [`fold_v1()`].
    pub fn folded(chars: [char; 3]) -> Self {
        let [a, b, c] = chars.map(fold_v1);
        Self {
            field: GramField::Folded,
            code: pack(a, b, c),
        }
    }

    /// The field this gram is looked up in.
    pub const fn field(self) -> GramField {
        self.field
    }

    /// The packed code, as stored in the field.
    pub const fn code(self) -> u64 {
        self.code
    }

    /// The three scalars, in order.
    pub fn chars(self) -> [char; 3] {
        [2 * SCALAR_BITS, SCALAR_BITS, 0].map(|shift| {
            char::from_u32(((self.code >> shift) & SCALAR_MASK) as u32)
                .expect("a gram packs three scalar values")
        })
    }

    /// The folded gram this gram implies: a document holding an exact gram
    /// holds the folded gram of the same window. A folded gram is its own
    /// image.
    pub fn to_folded(self) -> Self {
        Self::folded(self.chars())
    }
}

impl fmt::Display for Gram {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let text = self.chars().iter().collect::<String>();
        match self.field {
            GramField::Exact => write!(formatter, "{text:?}"),
            GramField::Folded => write!(formatter, "f{text:?}"),
        }
    }
}

/// Pack three scalars into a gram code: `a << 42 | b << 21 | c`.
///
/// ```
/// use helix_grep::gram;
///
/// assert_eq!(gram::pack('N', 'C', 'T'), (0x4E << 42) | (0x43 << 21) | 0x54);
/// assert_eq!(gram::pack('\u{10FFFF}', '\0', '\0'), 0x10FFFF << 42);
/// ```
pub const fn pack(a: char, b: char, c: char) -> u64 {
    ((a as u64) << (2 * SCALAR_BITS)) | ((b as u64) << SCALAR_BITS) | (c as u64)
}

/// The grams one document is indexed under, per field: sorted and distinct.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DocumentGrams {
    exact: Vec<u64>,
    folded: Vec<u64>,
}

impl DocumentGrams {
    /// Exact-field codes, sorted and distinct.
    pub fn exact(&self) -> &[u64] {
        &self.exact
    }

    /// Folded-field codes, sorted and distinct.
    pub fn folded(&self) -> &[u64] {
        &self.folded
    }

    /// Whether the document is indexed under `gram`.
    ///
    /// ```
    /// use helix_grep::gram::{self, Gram};
    ///
    /// let document = gram::index_grams("Kelvin");
    /// assert!(document.contains(Gram::exact(['K', 'e', 'l'])));
    /// assert!(!document.contains(Gram::exact(['k', 'e', 'l'])));
    /// assert!(document.contains(Gram::folded(['k', 'e', 'l'])));
    /// ```
    pub fn contains(&self, gram: Gram) -> bool {
        let codes = match gram.field {
            GramField::Exact => &self.exact,
            GramField::Folded => &self.folded,
        };
        codes.binary_search(&gram.code).is_ok()
    }
}

/// The grams scheme V1 indexes `text` under: every window of three scalars,
/// raw and folded, each field sorted and distinct. Text shorter than three
/// scalars has no grams.
///
/// ```
/// use helix_grep::gram::{self, Gram};
///
/// let document = gram::index_grams("ab\u{A0}1");
/// assert_eq!(
///     document.exact(),
///     [Gram::exact(['a', 'b', '\u{A0}']).code(), Gram::exact(['b', '\u{A0}', '1']).code()]
/// );
/// assert!(document.contains(Gram::folded(['A', 'B', ' '])));
/// assert!(document.contains(Gram::folded(['B', ' ', '0'])));
/// assert_eq!(gram::index_grams("ab"), gram::DocumentGrams::default());
/// ```
pub fn index_grams(text: &str) -> DocumentGrams {
    // Each step shifts the oldest scalar out of the 63-bit window, so one
    // pass packs every window without collecting the scalars.
    const WINDOW_MASK: u64 = (1 << (3 * SCALAR_BITS)) - 1;
    let (mut exact, mut folded): (Vec<u64>, Vec<u64>) = text
        .chars()
        .scan((0u64, 0u64), |(raw, low), c| {
            *raw = ((*raw << SCALAR_BITS) | u64::from(c)) & WINDOW_MASK;
            *low = ((*low << SCALAR_BITS) | u64::from(fold_v1(c))) & WINDOW_MASK;
            Some((*raw, *low))
        })
        .skip(2)
        .unzip();
    for codes in [&mut exact, &mut folded] {
        codes.sort_unstable();
        codes.dedup();
    }
    DocumentGrams { exact, folded }
}
