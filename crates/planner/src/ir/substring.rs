//! Substring-index filters: a scope's rows that a residual predicate
//! accepts, with candidates for the residual's substring conjuncts read from
//! substring indexes.
//!
//! Contract:
//!
//! - A [`SubstringFilterPlan`] returns exactly the rows of its scope that its
//!   residual accepts, the rows `ScanThenFilter { scope, residual }` returns,
//!   in the same order. The executor may scan the scope instead of reading
//!   the index; either way every row it returns passed the residual, which
//!   the scan path's evaluator decides.
//! - Its [`SubstringQueryPlan`] is derived from the residual and only from
//!   it: every row the residual accepts satisfies the query. A leaf is a
//!   top-level conjunct (or a disjunction of them) that reads one String
//!   property through `contains`, `starts_with`, `ends_with` or `matches`, on
//!   a property a substring index of the scope's label covers: the
//!   property's own index, else the label's all-strings index, whose
//!   document holds every String user property. So the index's candidates,
//!   plus the unpublished pending entities, hold every row the residual
//!   accepts.
//! - A dotted name is never a leaf: the evaluator falls back to a walk
//!   through nested objects for it, and no index holds nested values.
//! - Equal operands of a conjunction or a disjunction are one operand, so
//!   `contains(a, x) OR contains(b, x)` over one all-strings index is one
//!   leaf.
//! - The scope is a label scan, or an unordered index-only set of one label:
//!   its rows are found without reading records and in ascending ID order,
//!   which is also the order of the filter's rows.
//! - A literal pattern that plans to no grams (`All`) is not a leaf: such a
//!   conjunct cannot narrow anything, so it stays in the residual only.
//! - The residual can fail only through inputs every row reads alike:
//!   parameters, and `matches` patterns that are literals or parameters.
//!   Reading the index skips rows the scan would evaluate, so an error the
//!   residual raised on a skipped row would be lost: the executor checks
//!   those inputs before it reads the index, and scans when one fails. A
//!   residual that can fail on a value it reads from the row (arithmetic or
//!   negation of a value that is not a number, a `matches` pattern computed
//!   from the row) is not derived, and its scope is scanned.
//!
//! ```
//! use helix_ast::expr::{CompareOp, Expr, Predicate};
//! use helix_ast::grep::GrepPattern;
//! use helix_planner::catalog::{
//!     ElementKind, IndexCatalogSnapshot, SubstringIndexKey, SubstringSource,
//! };
//! use helix_planner::ir::{NodeAccessPlan, NodeAccessSourcePlan, NonEmptyString, PredicatePlan,
//!     SubstringFilterPlan, SubstringQueryPlan};
//!
//! let key = SubstringIndexKey::property(ElementKind::Node, "Resource", "payload").unwrap();
//! let indexes = IndexCatalogSnapshot::default().with_substring(key);
//! let scope = NodeAccessSourcePlan::new(NodeAccessPlan::LabelScan {
//!     label: NonEmptyString::new("Resource").unwrap(),
//! })
//! .unwrap();
//! let residual = PredicatePlan::new(Predicate::and(vec![
//!     Predicate::eq("status", 500),
//!     Predicate::contains("payload", "timeout"),
//!     Predicate::matches("payload", GrepPattern::regex(r"ERR-\d{4}")),
//! ]))
//! .unwrap();
//! let filter = SubstringFilterPlan::derive(scope.clone(), residual.clone(), &indexes).unwrap();
//! assert!(matches!(filter.query(), SubstringQueryPlan::And(leaves) if leaves.len() == 2));
//! assert_eq!(filter.residual(), &residual);
//!
//! // `ab` has no trigram, so nothing narrows the scope.
//! let short = PredicatePlan::new(Predicate::contains("payload", "ab")).unwrap();
//! assert!(SubstringFilterPlan::derive(scope.clone(), short, &indexes).is_none());
//!
//! // `status + 1` fails on a status that is not a number, on any row.
//! let fallible = PredicatePlan::new(Predicate::and(vec![
//!     Predicate::compare(Expr::prop("status").add(Expr::val(1)), CompareOp::Gt, Expr::val(0)),
//!     Predicate::contains("payload", "timeout"),
//! ]))
//! .unwrap();
//! assert!(SubstringFilterPlan::derive(scope.clone(), fallible, &indexes).is_none());
//!
//! // An all-strings index serves every property the label's own indexes
//! // do not, and equal leaves of a disjunction merge.
//! let all = SubstringIndexKey::try_new(ElementKind::Node, "Resource", SubstringSource::AllStrings);
//! let indexes = indexes.with_substring(all.unwrap());
//! let across = PredicatePlan::new(Predicate::or(vec![
//!     Predicate::matches("name", GrepPattern::literal("timeout").case_insensitive()),
//!     Predicate::matches("owner", GrepPattern::literal("timeout").case_insensitive()),
//! ]))
//! .unwrap();
//! let filter = SubstringFilterPlan::derive(scope, across, &indexes).unwrap();
//! let SubstringQueryPlan::Leaf(leaf) = filter.query() else {
//!     panic!("one leaf");
//! };
//! assert_eq!(leaf.key.source, SubstringSource::AllStrings);
//! ```

use helix_ast::expr::{Expr, Predicate};
use helix_ast::value::{PropertyInput, PropertyValue};
use serde::de::Error as DeError;
use serde::{Deserialize, Deserializer, Serialize};

use super::{AtLeast, GrepPatternKind, NonEmptyString, PredicatePlan};
use crate::catalog;

/// Leaves one substring query may hold. A disjunction past it is not
/// indexable; a conjunction keeps its first leaves up to it, which only
/// admits more candidates.
pub const MAX_SUBSTRING_QUERY_LEAVES: usize = helix_grep::gram::MAX_LEAVES;

/// A scope a substring filter can narrow.
pub trait SubstringScope {
    /// Element kind of the scope's rows.
    const ELEMENT: catalog::ElementKind;

    /// The label of every row of this scope when it can scope a substring
    /// filter: a label scan, or an unordered index-only set of one label.
    fn substring_scope_label(&self) -> Option<&NonEmptyString>;
}

/// The rows of `scope` that `residual` accepts, with index candidates for
/// `query`. See the [module docs](self).
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SubstringFilterPlan<S> {
    scope: S,
    query: SubstringQueryPlan,
    residual: PredicatePlan,
}

/// Boolean query over substring-index leaves.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubstringQueryPlan {
    /// Candidates of one pattern on one index.
    Leaf(SubstringLeafPlan),
    /// Rows that satisfy every operand.
    And(AtLeast<SubstringQueryPlan, 2>),
    /// Rows that satisfy at least one operand.
    Or(AtLeast<SubstringQueryPlan, 2>),
}

/// One pattern over the property one substring index covers.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SubstringLeafPlan {
    /// The index: element kind, label and property.
    pub key: catalog::SubstringIndexKey,
    /// Index identity and gram scheme, checked against the Active
    /// generation when the filter runs.
    pub index: catalog::SubstringIndexMeta,
    /// The pattern a matching row's String value has a match of.
    pub pattern: SubstringPatternPlan,
}

/// A literal or regex pattern, from a literal or a request parameter.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SubstringPatternPlan {
    /// How the text is read. `contains`, `starts_with` and `ends_with` are
    /// literals: the grams record no position.
    pub kind: GrepPatternKind,
    /// Pattern text.
    pub text: SubstringPatternText,
    /// Unicode simple case folding.
    pub case_insensitive: bool,
}

/// Substring pattern text.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubstringPatternText {
    /// Literal text whose gram plan is not `All`.
    Text(String),
    /// A request parameter, planned when the filter runs.
    Param(NonEmptyString),
}

impl SubstringPatternPlan {
    /// The pattern's grams for `text`, or `None` when the text has no gram
    /// plan (a regex the parser rejects): the verifier then decides alone.
    pub fn gram_query(&self, text: &str) -> Option<helix_grep::gram::GramQuery> {
        helix_grep::gram::plan_pattern(helix_grep::Pattern {
            kind: self.kind.into(),
            text,
            case_insensitive: self.case_insensitive,
        })
        .ok()
    }
}

impl<S: SubstringScope> SubstringFilterPlan<S> {
    /// The substring filter of `residual` over `scope`, or `None` when the
    /// scope cannot scope one, the residual can fail on a value it reads from
    /// the row, or
    /// no conjunct of `residual` reads a substring index of the scope's
    /// label.
    pub fn derive(
        scope: S,
        residual: PredicatePlan,
        indexes: &catalog::IndexCatalogSnapshot,
    ) -> Option<Self> {
        let label = scope.substring_scope_label()?;
        if !fails_only_through_shared_inputs(&residual) {
            return None;
        }
        let query = SubstringQueryPlan::derive(S::ELEMENT, label, residual.predicate(), indexes)?;
        Some(Self {
            scope,
            query,
            residual,
        })
    }

    /// The rows the filter considers.
    pub fn scope(&self) -> &S {
        &self.scope
    }

    /// Index candidates for the residual's substring conjuncts.
    pub fn query(&self) -> &SubstringQueryPlan {
        &self.query
    }

    /// The predicate every returned row satisfies.
    pub fn residual(&self) -> &PredicatePlan {
        &self.residual
    }
}

impl<'de, S> Deserialize<'de> for SubstringFilterPlan<S>
where
    S: SubstringScope + Deserialize<'de>,
{
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct Raw<S> {
            scope: S,
            query: SubstringQueryPlan,
            residual: PredicatePlan,
        }
        let raw = Raw::<S>::deserialize(deserializer)?;
        let label = raw.scope.substring_scope_label().ok_or_else(|| {
            D::Error::custom("a substring filter scope is a label scan or an unordered index set")
        })?;
        if !raw
            .query
            .leaves()
            .all(|leaf| leaf.key.element == S::ELEMENT && &leaf.key.label == label)
        {
            return Err(D::Error::custom(
                "every substring leaf reads an index of the scope's element kind and label",
            ));
        }
        if !fails_only_through_shared_inputs(&raw.residual) {
            return Err(D::Error::custom(
                "a substring filter residual can fail only through inputs every row reads alike",
            ));
        }
        Ok(Self {
            scope: raw.scope,
            query: raw.query,
            residual: raw.residual,
        })
    }
}

impl SubstringQueryPlan {
    /// The query a row `predicate` accepts always satisfies, over indexes of
    /// `element` rows with `label`, or `None` when no conjunct reads one.
    ///
    /// Only conjuncts are used: a row the predicate accepts satisfies each of
    /// them, so the conjunction of the indexable ones is implied, however
    /// many others are left out. A disjunction is indexable only when every
    /// branch is.
    fn derive(
        element: catalog::ElementKind,
        label: &NonEmptyString,
        predicate: &Predicate,
        indexes: &catalog::IndexCatalogSnapshot,
    ) -> Option<Self> {
        let mut conjuncts = Vec::new();
        collect_conjuncts(predicate, &mut conjuncts);
        let mut operands = Operands::default();
        // A plain loop: the first operand past the leaf bound ends the
        // conjunction, and the rest are never derived.
        for operand in conjuncts
            .into_iter()
            .filter_map(|conjunct| disjunction(element, label, conjunct, indexes))
        {
            if !operands.push(operand) {
                break;
            }
        }
        Self::and(operands.operands)
    }

    /// Every leaf, left to right.
    pub fn leaves(&self) -> Box<dyn Iterator<Item = &SubstringLeafPlan> + '_> {
        match self {
            Self::Leaf(leaf) => Box::new(core::iter::once(leaf)),
            Self::And(operands) | Self::Or(operands) => {
                Box::new(operands.iter().flat_map(Self::leaves))
            }
        }
    }

    fn and(mut operands: Vec<Self>) -> Option<Self> {
        match operands.len() {
            0 => None,
            1 => operands.pop(),
            _ => AtLeast::try_from_vec(operands).map(Self::And),
        }
    }
}

/// Whether `residual` can fail only through inputs every row reads alike: a
/// parameter, or a `matches` pattern that is a literal or a parameter. No
/// other part may fail on a value read from the row: arithmetic and
/// negation fail on a value that is not a number, and a `matches` pattern
/// computed from the row fails when it is not a valid pattern.
fn fails_only_through_shared_inputs(residual: &PredicatePlan) -> bool {
    use super::native::{Binary, Expression, Function, Unary};
    let mut shared = true;
    residual.resolved().visit(&mut |node| {
        shared &= match node {
            Expression::Unary(operation, _) => match operation {
                Unary::Negate => false,
                Unary::Not | Unary::IsNull | Unary::IsNotNull => true,
            },
            Expression::Binary(operation, _, right) => match operation {
                Binary::FloatAdd
                | Binary::FloatSubtract
                | Binary::FloatMultiply
                | Binary::FloatDivide
                | Binary::IntegerRemainder => false,
                Binary::Matches { .. } => {
                    matches!(
                        right.as_ref(),
                        Expression::Literal(_) | Expression::Parameter(_)
                    )
                }
                Binary::Equal
                | Binary::NotEqual
                | Binary::Less
                | Binary::LessEqual
                | Binary::Greater
                | Binary::GreaterEqual
                | Binary::StartsWith
                | Binary::EndsWith
                | Binary::Contains
                | Binary::MembershipOrScalarEquality => true,
            },
            // A scope row always holds its element, so its ID cannot fail.
            Expression::Function(function, _) => match function {
                Function::SaturatingId
                | Function::Timestamp
                | Function::DateTimeNow
                | Function::HasProperty(_)
                | Function::Between
                | Function::All
                | Function::Any => true,
            },
            Expression::Literal(_)
            | Expression::Slot(_)
            | Expression::Parameter(_)
            | Expression::Property(..)
            | Expression::Case { .. } => true,
            // The native adapter builds none of these.
            Expression::Index(..)
            | Expression::Slice { .. }
            | Expression::Aggregate { .. }
            | Expression::List(_)
            | Expression::Map(_)
            | Expression::SimpleCase(_)
            | Expression::HasLabel(..) => false,
            Expression::Connective(never, _) => match *never {},
        };
    });
    shared
}

/// Distinct operands of one conjunction or disjunction, in first-seen order,
/// holding at most [`MAX_SUBSTRING_QUERY_LEAVES`] leaves. A repeated operand
/// admits the same rows, so it is held once; the bound keeps the repeat
/// check linear in it.
#[derive(Default)]
struct Operands {
    operands: Vec<SubstringQueryPlan>,
    leaves: usize,
}

impl Operands {
    /// Holds `operand` unless an equal one is held; `false`, holding
    /// nothing, when its leaves would pass the bound.
    fn push(&mut self, operand: SubstringQueryPlan) -> bool {
        if self.operands.contains(&operand) {
            return true;
        }
        self.leaves += operand.leaves().count();
        if self.leaves > MAX_SUBSTRING_QUERY_LEAVES {
            return false;
        }
        self.operands.push(operand);
        true
    }
}

/// Top-level conjuncts of `predicate`, flattening nested conjunctions.
fn collect_conjuncts<'a>(predicate: &'a Predicate, out: &mut Vec<&'a Predicate>) {
    match predicate {
        Predicate::And { predicates } => predicates
            .iter()
            .for_each(|predicate| collect_conjuncts(predicate, out)),
        predicate => out.push(predicate),
    }
}

/// The query of one conjunct: a leaf, or a disjunction whose every branch is
/// one (a nested conjunction keeps its indexable conjuncts).
fn disjunction(
    element: catalog::ElementKind,
    label: &NonEmptyString,
    predicate: &Predicate,
    indexes: &catalog::IndexCatalogSnapshot,
) -> Option<SubstringQueryPlan> {
    match predicate {
        Predicate::Or { predicates } => {
            let mut branches = Operands::default();
            for branch in predicates {
                // A nested disjunction's branches are this one's.
                let flattened = match disjunction(element, label, branch, indexes)? {
                    SubstringQueryPlan::Or(nested) => nested.into_iter().collect(),
                    branch @ (SubstringQueryPlan::Leaf(_) | SubstringQueryPlan::And(_)) => {
                        vec![branch]
                    }
                };
                for branch in flattened {
                    if !branches.push(branch) {
                        return None;
                    }
                }
            }
            let mut branches = branches.operands;
            match branches.len() {
                0 => None,
                1 => branches.pop(),
                _ => AtLeast::try_from_vec(branches).map(SubstringQueryPlan::Or),
            }
        }
        Predicate::And { .. } => SubstringQueryPlan::derive(element, label, predicate, indexes),
        predicate => leaf(element, label, predicate, indexes).map(SubstringQueryPlan::Leaf),
    }
}

/// The leaf of one string predicate over a property a substring index of
/// `label` covers: the property's own index, else the label's all-strings
/// index.
fn leaf(
    element: catalog::ElementKind,
    label: &NonEmptyString,
    predicate: &Predicate,
    indexes: &catalog::IndexCatalogSnapshot,
) -> Option<SubstringLeafPlan> {
    let (property, kind, text, case_insensitive) = match predicate {
        Predicate::Contains {
            value: Expr::Property(property),
            substring: text,
        }
        | Predicate::StartsWith {
            value: Expr::Property(property),
            prefix: text,
        }
        | Predicate::EndsWith {
            value: Expr::Property(property),
            suffix: text,
        } => (property, GrepPatternKind::Literal, expr_text(text)?, false),
        Predicate::Matches {
            value: Expr::Property(property),
            pattern,
        } => {
            let (kind, text, case_insensitive) = GrepPatternKind::split(pattern);
            let text = match text {
                PropertyInput::Value(value) => constant_text(value)?,
                PropertyInput::Expr(expr) => expr_text(expr)?,
            };
            (property, kind, text, case_insensitive)
        }
        _ => return None,
    };
    // `$`-prefixed names are row-local or endpoint values, never a user
    // property an index covers. A dotted name the row does not hold reads a
    // nested object value, which no document holds.
    if property.starts_with('$') || property.contains('.') {
        return None;
    }
    let (key, index) = [
        catalog::SubstringSource::Property(NonEmptyString::new(property.as_str())?),
        catalog::SubstringSource::AllStrings,
    ]
    .into_iter()
    .map(|source| catalog::SubstringIndexKey::new(element, label.clone(), source))
    .find_map(|key| {
        let index = indexes.substring.get(&key)?.clone();
        Some((key, index))
    })?;
    let pattern = SubstringPatternPlan {
        kind,
        text,
        case_insensitive,
    };
    if let SubstringPatternText::Text(text) = &pattern.text {
        let query = pattern.gram_query(text)?;
        if query == helix_grep::gram::GramQuery::All {
            return None;
        }
    }
    Some(SubstringLeafPlan {
        key,
        index,
        pattern,
    })
}

fn expr_text(expr: &Expr) -> Option<SubstringPatternText> {
    match expr {
        Expr::Constant(value) => constant_text(value),
        Expr::Param(name) => NonEmptyString::new(name.clone()).map(SubstringPatternText::Param),
        _ => None,
    }
}

fn constant_text(value: &PropertyValue) -> Option<SubstringPatternText> {
    match value {
        PropertyValue::String(text) => Some(SubstringPatternText::Text(text.clone())),
        _ => None,
    }
}

#[cfg(test)]
mod tests;
