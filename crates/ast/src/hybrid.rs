//! Hybrid search: reciprocal rank fusion of one vector and one BM25 search.
//!
//! A hybrid step ([`crate::traversal::AstNode::HybridSearchNodes`] and its
//! edge and prefiltered `*Within` twins) runs a [`HybridVectorArm`] and a
//! [`HybridTextArm`] over one label and tenant, then ranks every ID either arm
//! found by `Σ 1 / (rrf_k + rank)`, with 1-based ranks summed in arm order
//! (vector, then text). Rows are ordered by that `$rrf_score` descending, then
//! `$id` ascending, and carry `$distance` / `$score` from the arms that found
//! them.
//!
//! Each arm's `k` is its own result count; the step's `limit` truncates only
//! the fused list. The server validates every count: the AST checks nothing
//! beyond its shape, apart from [`RrfK`] being positive.
//!
//! ```
//! use helix_ast::prelude::*;
//!
//! let vector = HybridVectorArm::new("embedding", vec![1.0, 0.0], 50);
//! let json = simd_json::to_string(&vector).unwrap();
//! assert_eq!(
//!     json,
//!     r#"{"property":"embedding","query_vector":{"value":{"f32_array":[1.0,0.0]}},"k":{"literal":50}}"#
//! );
//!
//! let text = HybridTextArm::with("body", PropertyInput::param("q"), Expr::param("k"));
//! let json = simd_json::to_string(&text).unwrap();
//! assert_eq!(
//!     json,
//!     r#"{"property":"body","query_text":{"expr":{"param":"q"}},"k":{"expr":{"param":"k"}}}"#
//! );
//!
//! assert_eq!(RrfK::default().get().get(), 60);
//! assert_eq!(RrfK::new(0), None);
//! assert_eq!(simd_json::to_string(&RrfK::new(10).unwrap()).unwrap(), "10");
//! ```

use std::num::NonZeroU32;

use helix_ast_arena_derive::ArenaMirror;
use serde::{Deserialize, Serialize};

use crate::expr::{ArenaStreamBound, StreamBound};
use crate::value::{ArenaPropertyInput, PropertyInput, PropertyValue};

/// The RRF smoothing constant `c` in `1 / (c + rank)`. Positive; defaults to
/// 60.
///
/// It is always serialized, and a request that omits it gets
/// [`RrfK::DEFAULT`]. Zero fails deserialization.
///
/// ```
/// use helix_ast::prelude::*;
///
/// assert_eq!(RrfK::DEFAULT, RrfK::default());
/// assert_eq!(RrfK::new(1).map(|k| k.get().get()), Some(1));
/// assert_eq!(RrfK::try_from(0_u32), Err("rrf_k must be positive"));
/// assert!(simd_json::from_slice::<RrfK>(&mut b"0".to_vec()).is_err());
/// assert_eq!(u32::from(RrfK::DEFAULT), 60);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "u32", into = "u32")]
pub struct RrfK(NonZeroU32);

impl RrfK {
    /// The default constant, 60.
    pub const DEFAULT: Self = Self(NonZeroU32::new(60).unwrap());

    /// The constant `value`, or `None` for zero.
    pub const fn new(value: u32) -> Option<Self> {
        match NonZeroU32::new(value) {
            Some(value) => Some(Self(value)),
            None => None,
        }
    }

    /// The constant.
    pub const fn get(self) -> NonZeroU32 {
        self.0
    }
}

impl Default for RrfK {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl TryFrom<u32> for RrfK {
    type Error = &'static str;

    fn try_from(value: u32) -> Result<Self, Self::Error> {
        Self::new(value).ok_or("rrf_k must be positive")
    }
}

impl From<RrfK> for u32 {
    fn from(value: RrfK) -> Self {
        value.0.get()
    }
}

/// The vector arm of a hybrid search: the `k` nearest `property` vectors to
/// `query_vector`, ranked by distance.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ArenaMirror)]
pub struct HybridVectorArm {
    /// Vector property; a vector index on the step's label must cover it.
    pub property: String,
    /// Query vector, as a literal or a request parameter.
    pub query_vector: PropertyInput,
    /// How many results this arm ranks.
    pub k: StreamBound,
}

impl HybridVectorArm {
    /// An arm with a literal `F32Array` query vector and a literal `k`.
    pub fn new(property: impl Into<String>, query_vector: Vec<f32>, k: usize) -> Self {
        Self::with(property, PropertyValue::F32Array(query_vector), k)
    }

    /// An arm with runtime inputs: the query vector and `k` may be request
    /// parameters or expressions. A literal vector must be `Vec<f32>` or
    /// `PropertyValue::F32Array`; the planner rejects any other literal.
    pub fn with(
        property: impl Into<String>,
        query_vector: impl Into<PropertyInput>,
        k: impl Into<StreamBound>,
    ) -> Self {
        Self {
            property: property.into(),
            query_vector: query_vector.into(),
            k: k.into(),
        }
    }
}

/// The BM25 arm of a hybrid search: the `k` best `property` matches for
/// `query_text`, ranked by score.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ArenaMirror)]
pub struct HybridTextArm {
    /// Text property; a text index on the step's label must cover it.
    pub property: String,
    /// Query text, as a literal or a request parameter.
    pub query_text: PropertyInput,
    /// How many results this arm ranks.
    pub k: StreamBound,
}

impl HybridTextArm {
    /// An arm with a literal query text and a literal `k`.
    pub fn new(property: impl Into<String>, query_text: impl Into<String>, k: usize) -> Self {
        Self::with(property, PropertyValue::String(query_text.into()), k)
    }

    /// An arm with runtime inputs: the query text and `k` may be request
    /// parameters or expressions.
    pub fn with(
        property: impl Into<String>,
        query_text: impl Into<PropertyInput>,
        k: impl Into<StreamBound>,
    ) -> Self {
        Self {
            property: property.into(),
            query_text: query_text.into(),
            k: k.into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::batch::read_batch;
    use crate::expr::Expr;
    use crate::graph::{EdgeRef, NodeRef};
    use crate::query::{QueryError, QueryRequest, MAX_REQUEST_JSON_DEPTH};
    use crate::traversal::{g, AstNode};

    fn parse(json: &str) -> Result<AstNode, simd_json::Error> {
        simd_json::from_slice(&mut json.as_bytes().to_vec())
    }

    fn arms(k: StreamBound) -> (HybridVectorArm, HybridTextArm) {
        (
            HybridVectorArm::with("embedding", PropertyInput::param("vector"), k.clone()),
            HybridTextArm::with("body", PropertyInput::param("q"), k),
        )
    }

    /// Every hybrid variant, built through its builder.
    fn steps() -> Vec<AstNode> {
        let (vector, text) = arms(StreamBound::Expr(Expr::param("k")));
        let tenant = Some(PropertyInput::param("tenant"));
        vec![
            g().hybrid_search_nodes(
                "Doc",
                vector.clone(),
                text.clone(),
                Expr::param("limit"),
                RrfK::new(5).unwrap(),
                tenant.clone(),
            )
            .into_ast(),
            g().hybrid_search_edges(
                "CITES",
                HybridVectorArm::new("embedding", vec![0.5, -1.0], 7),
                HybridTextArm::new("note", "graph", 9),
                4,
                RrfK::DEFAULT,
                None,
            )
            .into_ast(),
            g().n(NodeRef::ids([1, 2]))
                .hybrid_search("Doc", vector.clone(), text.clone(), 3, RrfK::DEFAULT, None)
                .into_ast(),
            g().e(EdgeRef::ids([7]))
                .hybrid_search(
                    "CITES",
                    vector,
                    text,
                    3,
                    RrfK::new(u32::MAX).unwrap(),
                    tenant,
                )
                .into_ast(),
        ]
    }

    #[test]
    fn every_hybrid_step_round_trips_and_always_writes_rrf_k() {
        for step in steps() {
            let json = simd_json::to_string(&step).unwrap();
            assert!(json.contains(r#""rrf_k":"#), "{json}");
            assert_eq!(parse(&json).unwrap(), step, "{json}");
        }
    }

    #[test]
    fn within_steps_wrap_their_input_first() {
        let json = steps()
            .into_iter()
            .skip(2)
            .map(|step| simd_json::to_string(&step).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            json[0],
            r#"{"hybrid_search_nodes_within":{"input":{"nodes":{"reference":{"ids":[1,2]}}},"label":"Doc","vector":{"property":"embedding","query_vector":{"expr":{"param":"vector"}},"k":{"expr":{"param":"k"}}},"text":{"property":"body","query_text":{"expr":{"param":"q"}},"k":{"expr":{"param":"k"}}},"rrf_k":60,"limit":{"literal":3}}}"#
        );
        assert_eq!(
            json[1],
            r#"{"hybrid_search_edges_within":{"input":{"edges":{"reference":{"ids":[7]}}},"label":"CITES","tenant_value":{"expr":{"param":"tenant"}},"vector":{"property":"embedding","query_vector":{"expr":{"param":"vector"}},"k":{"expr":{"param":"k"}}},"text":{"property":"body","query_text":{"expr":{"param":"q"}},"k":{"expr":{"param":"k"}}},"rrf_k":4294967295,"limit":{"literal":3}}}"#
        );
    }

    #[test]
    fn rrf_k_defaults_to_60_and_must_be_a_positive_u32() {
        let step = |rrf_k: &str| {
            format!(
                r#"{{"hybrid_search_edges":{{"label":"R","vector":{{"property":"v","query_vector":{{"value":{{"f32_array":[1.0]}}}},"k":{{"literal":1}}}},"text":{{"property":"t","query_text":{{"value":{{"string":"q"}}}},"k":{{"literal":1}}}}{rrf_k},"limit":{{"literal":1}}}}}}"#
            )
        };
        let rrf_k_of = |json: &str| match parse(json) {
            Ok(AstNode::HybridSearchEdges { rrf_k, .. }) => Ok(u32::from(rrf_k)),
            Ok(other) => panic!("{other:?}"),
            Err(error) => Err(error.to_string()),
        };
        assert_eq!(rrf_k_of(&step("")), Ok(60));
        assert_eq!(rrf_k_of(&step(r#","rrf_k":1"#)), Ok(1));
        assert_eq!(rrf_k_of(&step(r#","rrf_k":4294967295"#)), Ok(u32::MAX));
        assert!(rrf_k_of(&step(r#","rrf_k":0"#))
            .unwrap_err()
            .contains("rrf_k must be positive"));
        for invalid in ["4294967296", "-1", "1.5", r#""60""#, "null"] {
            assert!(
                rrf_k_of(&step(&format!(r#","rrf_k":{invalid}"#))).is_err(),
                "{invalid}"
            );
        }
    }

    /// No request struct denies unknown fields, so a misspelled `rrf_k` runs
    /// with the default, like every other optional field.
    #[test]
    fn unknown_step_and_arm_keys_are_ignored() {
        let json = r#"{"hybrid_search_nodes":{"label":"Doc","rrfK":5,"vector":{"property":"v","query_vector":{"value":{"f32_array":[1.0]}},"k":{"literal":2},"extra":1},"text":{"property":"t","query_text":{"value":{"string":"q"}},"k":{"literal":3}},"limit":{"literal":4}}}"#;
        assert_eq!(
            parse(json).unwrap(),
            g().hybrid_search_nodes(
                "Doc",
                HybridVectorArm::new("v", vec![1.0], 2),
                HybridTextArm::new("t", "q", 3),
                4,
                RrfK::DEFAULT,
                None,
            )
            .into_ast()
        );
    }

    #[test]
    fn hybrid_steps_are_read_only_unless_their_input_mutates() {
        for step in steps() {
            assert!(step.is_read_only(), "{step:?}");
        }
        let (vector, text) = arms(StreamBound::Literal(1));
        let after_write = g()
            .add_n("Doc", Vec::<(String, PropertyValue)>::new())
            .hybrid_search("Doc", vector, text, 1, RrfK::DEFAULT, None)
            .into_ast();
        assert!(!after_write.is_read_only());
    }

    /// Each arm input, each count and the limit nest one level below the step,
    /// so a deep expression in any of them counts toward the request bound,
    /// in the source forms and the prefiltered form alike.
    #[test]
    fn nesting_counts_every_arm_input_bound_and_the_limit() {
        let deep = |levels: usize| (0..levels).fold(Expr::param("p"), |inner, _| inner.neg_expr());
        // Form 0 is the prefiltered step, 1 the node source, 2 the edge source.
        let step = |form: usize, position: usize, levels: usize| {
            let input = |at: usize| match position == at {
                true => PropertyInput::Expr(deep(levels)),
                false => PropertyInput::param("p"),
            };
            let bound = |at: usize| match position == at {
                true => StreamBound::Expr(deep(levels)),
                false => StreamBound::Literal(1),
            };
            let vector = HybridVectorArm::with("v", input(1), bound(2));
            let text = HybridTextArm::with("t", input(3), bound(4));
            let (limit, tenant) = (bound(5), Some(input(0)));
            match form {
                0 => {
                    let step = g().n(NodeRef::All).hybrid_search(
                        "Doc",
                        vector,
                        text,
                        limit,
                        RrfK::DEFAULT,
                        tenant,
                    );
                    (step.clone().into_ast(), read_batch().var_as("r", step))
                }
                1 => {
                    let step =
                        g().hybrid_search_nodes("Doc", vector, text, limit, RrfK::DEFAULT, tenant);
                    (step.clone().into_ast(), read_batch().var_as("r", step))
                }
                _ => {
                    let step = g().hybrid_search_edges(
                        "CITES",
                        vector,
                        text,
                        limit,
                        RrfK::DEFAULT,
                        tenant,
                    );
                    (step.clone().into_ast(), read_batch().var_as("r", step))
                }
            }
        };
        // Inputs: step > input > `levels` negations > the param. Bounds skip
        // the input level. The prefiltered step's input AST is shallower.
        for form in 0..3 {
            for position in 0..6 {
                let input_level = usize::from(matches!(position, 0 | 1 | 3));
                assert_eq!(
                    step(form, position, 10).0.nesting_depth(),
                    1 + input_level + 11,
                    "form {form}, position {position}"
                );
                let request = |levels: usize| QueryRequest::read(step(form, position, levels).1);
                assert!(request(10).check_nesting().is_ok());
                assert!(
                    matches!(
                        request(MAX_REQUEST_JSON_DEPTH).check_nesting(),
                        Err(QueryError::NestingTooDeep { .. })
                    ),
                    "form {form}, position {position}"
                );
            }
        }
    }
}
