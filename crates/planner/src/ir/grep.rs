//! Grep step plan: a row-preserving exact-text or regex filter over one String
//! property of the current rows.
//!
//! Contract:
//!
//! - Rows keep their input order, duplicates, bindings and annotations. A row
//!   is kept when its element has label `label` and a String `property` with
//!   at least one match; kept rows gain `$match_count` and `$matches`.
//! - Literal pattern text is validated here, at plan time. Native lowering
//!   first replaces a bound request parameter with its value, so a bound
//!   pattern is literal text here too and an invalid one fails planning,
//!   whatever rows reach the step. Text still supplied by an expression (an
//!   unbound or `for_each` late-bound parameter) is validated when the step
//!   runs, with the same matcher and the same `invalid_grep_pattern` code.
//! - The step reads only the rows it is given: no index, no catalog lookup.
//!
//! ```
//! use helix_ast::grep::GrepPattern;
//! use helix_planner::catalog::ElementKind;
//! use helix_planner::ir::{GrepPatternText, GrepPlan, GrepPlanError};
//!
//! let plan = GrepPlan::new(
//!     ElementKind::Node,
//!     "Paragraph",
//!     "text",
//!     &GrepPattern::regex(r"NCT\d{8}"),
//! )
//! .unwrap();
//! assert_eq!(plan.pattern.text, GrepPatternText::Text(r"NCT\d{8}".to_owned()));
//!
//! let param = GrepPlan::new(ElementKind::Node, "Paragraph", "text", &GrepPattern::regex_param("p"));
//! assert!(matches!(param.unwrap().pattern.text, GrepPatternText::Expr(_)));
//!
//! let empty = GrepPlan::new(ElementKind::Node, "Paragraph", "text", &GrepPattern::regex("a*"));
//! assert!(matches!(empty, Err(GrepPlanError::InvalidPattern(_))));
//! ```

use helix_ast::expr::Expr;
use helix_ast::grep::GrepPattern;
use helix_ast::value::{PropertyInput, PropertyValue};
use serde::{Deserialize, Serialize};

use super::{
    ExprPlanError, NameField, NonEmptyString, SearchQueryExprPlan, SearchQueryExprPlanError,
};
use crate::catalog;

/// Grep over one String property of the current node or edge rows.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GrepPlan {
    /// Element kind of the rows; a row of the other kind is an execution error.
    pub element: catalog::ElementKind,
    /// Label a row's element must carry to be kept.
    pub label: NonEmptyString,
    /// Property searched; only String values can match.
    pub property: NonEmptyString,
    /// Pattern matched against the property.
    pub pattern: GrepPatternPlan,
}

/// A grep pattern whose literal text, if any, has been validated.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GrepPatternPlan {
    /// How the text is read.
    pub kind: GrepPatternKind,
    /// The pattern text, or the expression that supplies it.
    pub text: GrepPatternText,
    /// Unicode simple case folding.
    pub case_insensitive: bool,
}

/// How grep pattern text is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GrepPatternKind {
    /// Exact substring.
    Literal,
    /// Rust regex syntax.
    Regex,
}

/// Grep pattern text.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GrepPatternText {
    /// Literal text, validated at plan time.
    Text(String),
    /// Runtime expression (a parameter not bound at plan time), evaluated
    /// once per step execution and validated then.
    Expr(SearchQueryExprPlan),
}

/// Why a grep step cannot be planned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GrepPlanError {
    /// The label or property name is empty.
    EmptyName(NameField),
    /// The literal pattern is not a string or the matcher rejects it.
    InvalidPattern(String),
    /// The runtime pattern expression is invalid.
    Expression(ExprPlanError),
}

impl GrepPatternKind {
    /// The kind, text and case flag of an AST pattern.
    ///
    /// ```
    /// use helix_ast::grep::GrepPattern;
    /// use helix_planner::ir::GrepPatternKind;
    ///
    /// let pattern = GrepPattern::regex_param("p").case_insensitive();
    /// let (kind, _text, case_insensitive) = GrepPatternKind::split(&pattern);
    /// assert_eq!((kind, case_insensitive), (GrepPatternKind::Regex, true));
    /// ```
    pub fn split(pattern: &GrepPattern) -> (Self, &PropertyInput, bool) {
        match pattern {
            GrepPattern::Literal {
                text,
                case_insensitive,
            } => (Self::Literal, text, *case_insensitive),
            GrepPattern::Regex {
                text,
                case_insensitive,
            } => (Self::Regex, text, *case_insensitive),
        }
    }
}

impl From<GrepPatternKind> for helix_grep::PatternKind {
    fn from(kind: GrepPatternKind) -> Self {
        match kind {
            GrepPatternKind::Literal => Self::Literal,
            GrepPatternKind::Regex => Self::Regex,
        }
    }
}

impl GrepPlan {
    /// Validate a grep step over `element` rows.
    pub fn new(
        element: catalog::ElementKind,
        label: &str,
        property: &str,
        pattern: &GrepPattern,
    ) -> Result<Self, GrepPlanError> {
        let label = NonEmptyString::new(label).ok_or(GrepPlanError::EmptyName(NameField::Label))?;
        let property =
            NonEmptyString::new(property).ok_or(GrepPlanError::EmptyName(NameField::Property))?;
        let (kind, text, case_insensitive) = GrepPatternKind::split(pattern);
        let text = match text {
            PropertyInput::Value(PropertyValue::String(text))
            | PropertyInput::Expr(Expr::Constant(PropertyValue::String(text))) => {
                helix_grep::Matcher::compile(helix_grep::Pattern {
                    kind: kind.into(),
                    text,
                    case_insensitive,
                })
                .map_err(|helix_grep::GrepError::InvalidPattern(message)| {
                    GrepPlanError::InvalidPattern(message)
                })?;
                GrepPatternText::Text(text.clone())
            }
            PropertyInput::Value(_) | PropertyInput::Expr(Expr::Constant(_)) => {
                return Err(GrepPlanError::InvalidPattern(
                    "pattern text must be a string".to_owned(),
                ));
            }
            PropertyInput::Expr(expr) => SearchQueryExprPlan::new(expr.clone())
                .map(GrepPatternText::Expr)
                .map_err(|error| match error {
                    SearchQueryExprPlanError::StaticLiteral => {
                        unreachable!("constant pattern expressions are handled above")
                    }
                    SearchQueryExprPlanError::Expression(error) => GrepPlanError::Expression(error),
                })?,
        };
        Ok(Self {
            element,
            label,
            property,
            pattern: GrepPatternPlan {
                kind,
                text,
                case_insensitive,
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn literal_text_is_validated_at_plan_time() {
        let plan = |pattern: GrepPattern| {
            GrepPlan::new(catalog::ElementKind::Edge, "CITES", "note", &pattern)
        };
        let ok = plan(GrepPattern::literal("a.b").case_insensitive()).unwrap();
        assert_eq!(ok.element, catalog::ElementKind::Edge);
        assert_eq!(
            ok.pattern,
            GrepPatternPlan {
                kind: GrepPatternKind::Literal,
                text: GrepPatternText::Text("a.b".to_owned()),
                case_insensitive: true,
            }
        );
        for invalid in [
            GrepPattern::regex("("),
            GrepPattern::regex("x*"),
            GrepPattern::literal(""),
            GrepPattern::Regex {
                text: PropertyInput::Value(PropertyValue::I64(1)),
                case_insensitive: false,
            },
            GrepPattern::Literal {
                text: PropertyInput::Expr(Expr::Constant(PropertyValue::Null)),
                case_insensitive: false,
            },
        ] {
            assert!(
                matches!(plan(invalid.clone()), Err(GrepPlanError::InvalidPattern(_))),
                "{invalid:?}"
            );
        }
        let constant = GrepPattern::Regex {
            text: PropertyInput::Expr(Expr::Constant(PropertyValue::String("b+".into()))),
            case_insensitive: false,
        };
        assert_eq!(
            plan(constant).unwrap().pattern.text,
            GrepPatternText::Text("b+".to_owned())
        );
    }

    #[test]
    fn parameter_text_is_left_for_execution() {
        let plan = GrepPlan::new(
            catalog::ElementKind::Node,
            "Paragraph",
            "text",
            &GrepPattern::literal_param("needle"),
        )
        .unwrap();
        let GrepPatternText::Expr(expr) = &plan.pattern.text else {
            panic!("expected a runtime pattern");
        };
        assert_eq!(expr.expr(), &Expr::param("needle"));
        assert_eq!(
            GrepPlan::new(
                catalog::ElementKind::Node,
                "Paragraph",
                "text",
                &GrepPattern::literal_param(""),
            ),
            Err(GrepPlanError::Expression(ExprPlanError::EmptyName {
                field: NameField::Param
            }))
        );
    }

    #[test]
    fn names_must_be_non_empty() {
        let pattern = GrepPattern::literal("x");
        assert_eq!(
            GrepPlan::new(catalog::ElementKind::Node, "", "text", &pattern),
            Err(GrepPlanError::EmptyName(NameField::Label))
        );
        assert_eq!(
            GrepPlan::new(catalog::ElementKind::Node, "Paragraph", "", &pattern),
            Err(GrepPlanError::EmptyName(NameField::Property))
        );
    }

    #[test]
    fn plans_round_trip_through_serde() {
        for pattern in [GrepPattern::regex(r"\d+"), GrepPattern::regex_param("p")] {
            let plan =
                GrepPlan::new(catalog::ElementKind::Node, "Paragraph", "text", &pattern).unwrap();
            let json = serde_json::to_string(&plan).unwrap();
            assert_eq!(serde_json::from_str::<GrepPlan>(&json).unwrap(), plan);
        }
    }
}
