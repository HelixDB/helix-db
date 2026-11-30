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
//!   a property a substring index of the scope's label covers. So the
//!   index's candidates, plus the unpublished pending entities, hold every
//!   row the residual accepts.
//! - The scope is a label scan, or an unordered index-only set of one label:
//!   its rows are found without reading records and in ascending ID order,
//!   which is also the order of the filter's rows.
//! - A literal pattern that plans to no grams (`All`) is not a leaf: such a
//!   conjunct cannot narrow anything, so it stays in the residual only.
//!
//! ```
//! use helix_ast::expr::Predicate;
//! use helix_ast::grep::GrepPattern;
//! use helix_planner::catalog::{ElementKind, IndexCatalogSnapshot, SubstringIndexKey};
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
//! assert!(SubstringFilterPlan::derive(scope, short, &indexes).is_none());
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
    /// scope cannot scope one or no conjunct of `residual` reads a substring
    /// index of the scope's label.
    pub fn derive(
        scope: S,
        residual: PredicatePlan,
        indexes: &catalog::IndexCatalogSnapshot,
    ) -> Option<Self> {
        let label = scope.substring_scope_label()?;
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
        let mut leaves = 0;
        let operands = conjuncts
            .into_iter()
            .filter_map(|conjunct| disjunction(element, label, conjunct, indexes))
            .take_while(|operand| {
                leaves += operand.leaves().count();
                leaves <= MAX_SUBSTRING_QUERY_LEAVES
            })
            .collect::<Vec<_>>();
        Self::and(operands)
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
            let branches = predicates
                .iter()
                .map(|branch| disjunction(element, label, branch, indexes))
                .collect::<Option<Vec<_>>>()?;
            let query = match branches.len() {
                0 => return None,
                1 => branches.into_iter().next()?,
                _ => SubstringQueryPlan::Or(AtLeast::try_from_vec(branches)?),
            };
            (query.leaves().count() <= MAX_SUBSTRING_QUERY_LEAVES).then_some(query)
        }
        Predicate::And { .. } => SubstringQueryPlan::derive(element, label, predicate, indexes),
        predicate => leaf(element, label, predicate, indexes).map(SubstringQueryPlan::Leaf),
    }
}

/// The leaf of one string predicate over a property a substring index of
/// `label` covers.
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
    // property an index covers.
    if property.starts_with('$') {
        return None;
    }
    let key = catalog::SubstringIndexKey::property(element, label.as_ref(), property.as_str())?;
    let index = indexes.substring.get(&key)?.clone();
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
