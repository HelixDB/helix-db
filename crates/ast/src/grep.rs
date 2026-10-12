//! Grep patterns: exact-text and regex search over one string property.
//!
//! A [`GrepPattern`] is used by the grep step
//! ([`crate::traversal::AstNode::GrepNodesWithin`] and `GrepEdgesWithin`) and
//! by the boolean [`crate::expr::Predicate::Matches`].
//! The pattern text is a [`PropertyInput`], so it can be a literal or a request
//! parameter; the server compiles it once per step execution and rejects an
//! invalid pattern with the `invalid_grep_pattern` error code.
//!
//! Dialect: Rust regex syntax (RE2 class, Unicode-aware). `Literal` text has no
//! metacharacters. `case_insensitive` is Unicode simple case folding. Search is
//! unanchored, and patterns that can match the empty string are rejected.
//!
//! ```
//! use helix_ast::prelude::*;
//!
//! let pattern = GrepPattern::regex(r"NCT\d{8}");
//! let json = simd_json::to_string(&pattern).unwrap();
//! assert_eq!(
//!     json,
//!     r#"{"regex":{"text":{"value":{"string":"NCT\\d{8}"}},"case_insensitive":false}}"#
//! );
//!
//! let pattern = GrepPattern::literal_param("needle").case_insensitive();
//! let json = simd_json::to_string(&pattern).unwrap();
//! assert_eq!(
//!     json,
//!     r#"{"literal":{"text":{"expr":{"param":"needle"}},"case_insensitive":true}}"#
//! );
//! ```

use helix_ast_arena_derive::ArenaMirror;
use serde::{Deserialize, Serialize};

use crate::value::{ArenaPropertyInput, PropertyInput, PropertyValue};

/// A pattern matched against one string value.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ArenaMirror)]
#[serde(rename_all = "snake_case")]
pub enum GrepPattern {
    /// Exact substring: regex metacharacters have no meaning.
    Literal {
        /// The substring, as a literal or a request parameter.
        text: PropertyInput,
        /// Unicode simple case folding.
        #[serde(default)]
        case_insensitive: bool,
    },
    /// Rust regex syntax, searched unanchored.
    Regex {
        /// The regex, as a literal or a request parameter.
        text: PropertyInput,
        /// Unicode simple case folding, as `(?i)`.
        #[serde(default)]
        case_insensitive: bool,
    },
}

impl GrepPattern {
    /// An exact-substring pattern.
    pub fn literal(text: impl Into<String>) -> Self {
        Self::Literal {
            text: PropertyInput::Value(PropertyValue::String(text.into())),
            case_insensitive: false,
        }
    }

    /// A regex pattern.
    pub fn regex(text: impl Into<String>) -> Self {
        Self::Regex {
            text: PropertyInput::Value(PropertyValue::String(text.into())),
            case_insensitive: false,
        }
    }

    /// An exact-substring pattern read from a request parameter.
    pub fn literal_param(name: impl Into<String>) -> Self {
        Self::Literal {
            text: PropertyInput::param(name),
            case_insensitive: false,
        }
    }

    /// A regex pattern read from a request parameter.
    pub fn regex_param(name: impl Into<String>) -> Self {
        Self::Regex {
            text: PropertyInput::param(name),
            case_insensitive: false,
        }
    }

    /// The same pattern with Unicode simple case folding.
    pub fn case_insensitive(self) -> Self {
        match self {
            Self::Literal { text, .. } => Self::Literal {
                text,
                case_insensitive: true,
            },
            Self::Regex { text, .. } => Self::Regex {
                text,
                case_insensitive: true,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expr::Expr;

    #[test]
    fn serde_round_trips_every_shape() {
        for pattern in [
            GrepPattern::literal("c.68_69delAG"),
            GrepPattern::regex(r"NCT\d{8}").case_insensitive(),
            GrepPattern::literal_param("p").case_insensitive(),
            GrepPattern::regex_param("p"),
        ] {
            let json = simd_json::to_string(&pattern).unwrap();
            let mut bytes = json.into_bytes();
            let parsed: GrepPattern = simd_json::from_slice(&mut bytes).unwrap();
            assert_eq!(parsed, pattern);
        }
    }

    #[test]
    fn grep_steps_round_trip_with_the_documented_wire_shape() {
        use crate::graph::{EdgeRef, NodeRef};
        use crate::traversal::{g, AstNode};

        let node_step = g()
            .n(NodeRef::ids([1, 2]))
            .grep("Paragraph", "text", GrepPattern::regex(r"NCT\d{8}"))
            .into_ast();
        let json = simd_json::to_string(&node_step).unwrap();
        assert_eq!(
            json,
            r#"{"grep_nodes_within":{"input":{"nodes":{"reference":{"ids":[1,2]}}},"label":"Paragraph","property":"text","pattern":{"regex":{"text":{"value":{"string":"NCT\\d{8}"}},"case_insensitive":false}}}}"#
        );
        let mut bytes = json.into_bytes();
        assert_eq!(
            simd_json::from_slice::<AstNode>(&mut bytes).unwrap(),
            node_step
        );

        let edge_step = g()
            .e(EdgeRef::ids([7]))
            .grep(
                "CITES",
                "note",
                GrepPattern::literal_param("p").case_insensitive(),
            )
            .into_ast();
        let AstNode::GrepEdgesWithin {
            input,
            label,
            property,
            pattern,
        } = &edge_step
        else {
            panic!("expected an edge grep step");
        };
        assert!(matches!(input.as_ref(), AstNode::Edges { .. }));
        assert_eq!((label.as_str(), property.as_str()), ("CITES", "note"));
        assert_eq!(pattern, &GrepPattern::literal_param("p").case_insensitive());
        let json = simd_json::to_string(&edge_step).unwrap();
        assert!(json.contains(
            r#""pattern":{"literal":{"text":{"expr":{"param":"p"}},"case_insensitive":true}}"#
        ));
        let mut bytes = json.into_bytes();
        assert_eq!(
            simd_json::from_slice::<AstNode>(&mut bytes).unwrap(),
            edge_step
        );
        assert!(edge_step.is_read_only());
    }

    #[test]
    fn matches_predicate_round_trips_with_the_documented_wire_shape() {
        use crate::expr::Predicate;

        let predicate =
            Predicate::matches("text", GrepPattern::literal_param("p").case_insensitive());
        let json = simd_json::to_string(&predicate).unwrap();
        assert_eq!(
            json,
            r#"{"matches":{"value":{"property":"text"},"pattern":{"literal":{"text":{"expr":{"param":"p"}},"case_insensitive":true}}}}"#
        );
        let nested = Predicate::not(Predicate::or(vec![
            predicate.clone(),
            Predicate::matches("title", GrepPattern::regex(r"rs\d+")),
        ]));
        for predicate in [predicate, nested] {
            let mut bytes = simd_json::to_string(&predicate).unwrap().into_bytes();
            assert_eq!(
                simd_json::from_slice::<Predicate>(&mut bytes).unwrap(),
                predicate
            );
        }

        let mut bytes =
            br#"{"matches":{"value":{"property":"text"},"pattern":{"regex":{"text":{"value":{"string":"a+"}}}}}}"#
                .to_vec();
        assert_eq!(
            simd_json::from_slice::<Predicate>(&mut bytes).unwrap(),
            Predicate::matches("text", GrepPattern::regex("a+"))
        );
    }

    #[test]
    fn case_insensitive_defaults_to_false() {
        let mut bytes = br#"{"literal":{"text":{"expr":{"param":"p"}}}}"#.to_vec();
        let parsed: GrepPattern = simd_json::from_slice(&mut bytes).unwrap();
        assert_eq!(
            parsed,
            GrepPattern::Literal {
                text: PropertyInput::Expr(Expr::param("p")),
                case_insensitive: false,
            }
        );
    }
}
