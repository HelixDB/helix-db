//! Exact executable cardinality contracts.
//!
//! Count plans are physical programs. Each variant names the primitive the
//! interpreter must execute; the interpreter must not replace it with a
//! different access, batching, ordering, or materialization strategy.

use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize};

use crate::{catalog, exec, ir};

/// Failure to construct a physical equality contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecEqualityContractError {
    /// A non-unique node index was required.
    ExpectedNodeNonUnique,
    /// A unique node index was required.
    ExpectedNodeUnique,
    /// A non-unique edge index was required.
    ExpectedEdgeNonUnique,
    /// A unique edge index was required.
    ExpectedEdgeUnique,
    /// A reflexive, physically indexed equality value was required.
    ExpectedIndexedValue,
}

impl std::fmt::Display for ExecEqualityContractError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ExpectedNodeNonUnique => f.write_str("expected a non-unique node equality index"),
            Self::ExpectedNodeUnique => f.write_str("expected a unique node equality index"),
            Self::ExpectedEdgeNonUnique => f.write_str("expected a non-unique edge equality index"),
            Self::ExpectedEdgeUnique => f.write_str("expected a unique edge equality index"),
            Self::ExpectedIndexedValue => {
                f.write_str("expected a reflexive physically indexed equality value")
            }
        }
    }
}

impl std::error::Error for ExecEqualityContractError {}

/// Node equality index proven to be non-unique.
///
/// ```
/// use helix_planner::{catalog, exec, ir};
///
/// let metadata = catalog::NodeEqualityIndexMeta::new(
///     ir::NonEmptyString::new("user_email").unwrap(),
/// );
/// let index = exec::ExecNodeNonUniqueEqualityIndex::try_from(metadata).unwrap();
/// assert_eq!(index.metadata().index_id.as_ref(), "user_email");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct ExecNodeNonUniqueEqualityIndex(catalog::NodeEqualityIndexMeta);

impl ExecNodeNonUniqueEqualityIndex {
    /// Borrow the validated catalog metadata.
    pub const fn metadata(&self) -> &catalog::NodeEqualityIndexMeta {
        &self.0
    }
}

impl TryFrom<catalog::NodeEqualityIndexMeta> for ExecNodeNonUniqueEqualityIndex {
    type Error = ExecEqualityContractError;

    fn try_from(value: catalog::NodeEqualityIndexMeta) -> Result<Self, Self::Error> {
        match value.uniqueness {
            catalog::IndexUniqueness::NonUnique => Ok(Self(value)),
            catalog::IndexUniqueness::Unique => {
                Err(ExecEqualityContractError::ExpectedNodeNonUnique)
            }
        }
    }
}

impl<'de> Deserialize<'de> for ExecNodeNonUniqueEqualityIndex {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        catalog::NodeEqualityIndexMeta::deserialize(deserializer)?
            .try_into()
            .map_err(D::Error::custom)
    }
}

/// Node equality index proven to be unique.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct ExecNodeUniqueEqualityIndex(catalog::NodeEqualityIndexMeta);

impl ExecNodeUniqueEqualityIndex {
    /// Borrow the validated catalog metadata.
    pub const fn metadata(&self) -> &catalog::NodeEqualityIndexMeta {
        &self.0
    }
}

impl TryFrom<catalog::NodeEqualityIndexMeta> for ExecNodeUniqueEqualityIndex {
    type Error = ExecEqualityContractError;

    fn try_from(value: catalog::NodeEqualityIndexMeta) -> Result<Self, Self::Error> {
        match value.uniqueness {
            catalog::IndexUniqueness::Unique => Ok(Self(value)),
            catalog::IndexUniqueness::NonUnique => {
                Err(ExecEqualityContractError::ExpectedNodeUnique)
            }
        }
    }
}

impl<'de> Deserialize<'de> for ExecNodeUniqueEqualityIndex {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        catalog::NodeEqualityIndexMeta::deserialize(deserializer)?
            .try_into()
            .map_err(D::Error::custom)
    }
}

/// Edge equality index proven to be non-unique.
///
/// ```
/// use helix_planner::{catalog, exec, ir};
///
/// let metadata = catalog::EdgeEqualityIndexMeta::new(
///     ir::NonEmptyString::new("follows_since").unwrap(),
/// );
/// let index = exec::ExecEdgeNonUniqueEqualityIndex::try_from(metadata.clone()).unwrap();
/// assert_eq!(index.metadata().index_id.as_ref(), "follows_since");
/// assert_eq!(
///     exec::ExecEdgeUniqueEqualityIndex::try_from(metadata),
///     Err(exec::ExecEqualityContractError::ExpectedEdgeUnique)
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct ExecEdgeNonUniqueEqualityIndex(catalog::EdgeEqualityIndexMeta);

impl ExecEdgeNonUniqueEqualityIndex {
    /// Borrow the validated catalog metadata.
    pub const fn metadata(&self) -> &catalog::EdgeEqualityIndexMeta {
        &self.0
    }
}

impl TryFrom<catalog::EdgeEqualityIndexMeta> for ExecEdgeNonUniqueEqualityIndex {
    type Error = ExecEqualityContractError;

    fn try_from(value: catalog::EdgeEqualityIndexMeta) -> Result<Self, Self::Error> {
        match value.uniqueness {
            catalog::IndexUniqueness::NonUnique => Ok(Self(value)),
            catalog::IndexUniqueness::Unique => {
                Err(ExecEqualityContractError::ExpectedEdgeNonUnique)
            }
        }
    }
}

impl<'de> Deserialize<'de> for ExecEdgeNonUniqueEqualityIndex {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        catalog::EdgeEqualityIndexMeta::deserialize(deserializer)?
            .try_into()
            .map_err(D::Error::custom)
    }
}

/// Edge equality index proven to be unique.
///
/// ```
/// use helix_planner::{catalog, exec, ir};
///
/// let metadata = catalog::EdgeEqualityIndexMeta::new(
///     ir::NonEmptyString::new("paid_event").unwrap(),
/// )
/// .with_uniqueness(catalog::IndexUniqueness::Unique);
/// let index = exec::ExecEdgeUniqueEqualityIndex::try_from(metadata.clone()).unwrap();
/// assert_eq!(index.metadata().index_id.as_ref(), "paid_event");
/// assert_eq!(
///     exec::ExecEdgeNonUniqueEqualityIndex::try_from(metadata),
///     Err(exec::ExecEqualityContractError::ExpectedEdgeNonUnique)
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct ExecEdgeUniqueEqualityIndex(catalog::EdgeEqualityIndexMeta);

impl ExecEdgeUniqueEqualityIndex {
    /// Borrow the validated catalog metadata.
    pub const fn metadata(&self) -> &catalog::EdgeEqualityIndexMeta {
        &self.0
    }
}

impl TryFrom<catalog::EdgeEqualityIndexMeta> for ExecEdgeUniqueEqualityIndex {
    type Error = ExecEqualityContractError;

    fn try_from(value: catalog::EdgeEqualityIndexMeta) -> Result<Self, Self::Error> {
        match value.uniqueness {
            catalog::IndexUniqueness::Unique => Ok(Self(value)),
            catalog::IndexUniqueness::NonUnique => {
                Err(ExecEqualityContractError::ExpectedEdgeUnique)
            }
        }
    }
}

impl<'de> Deserialize<'de> for ExecEdgeUniqueEqualityIndex {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        catalog::EdgeEqualityIndexMeta::deserialize(deserializer)?
            .try_into()
            .map_err(D::Error::custom)
    }
}

/// Equality value proven to have a reflexive physical index encoding.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(transparent)]
pub struct ExecIndexedEqualityValue(ir::SecondaryIndexLiteral);

impl ExecIndexedEqualityValue {
    /// Borrow the validated literal.
    pub const fn literal(&self) -> &ir::SecondaryIndexLiteral {
        &self.0
    }
}

impl TryFrom<ir::SecondaryIndexLiteral> for ExecIndexedEqualityValue {
    type Error = ExecEqualityContractError;

    fn try_from(value: ir::SecondaryIndexLiteral) -> Result<Self, Self::Error> {
        match value.semantics() {
            ir::LiteralEqualityIndexValueSemantics::Indexed => Ok(Self(value)),
            ir::LiteralEqualityIndexValueSemantics::AuthoritativeNull
            | ir::LiteralEqualityIndexValueSemantics::NonReflexive => {
                Err(ExecEqualityContractError::ExpectedIndexedValue)
            }
        }
    }
}

impl<'de> Deserialize<'de> for ExecIndexedEqualityValue {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        ir::SecondaryIndexLiteral::deserialize(deserializer)?
            .try_into()
            .map_err(D::Error::custom)
    }
}

/// Small executable arithmetic expression for count windows.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecUsizeExpr {
    /// Literal value.
    Literal(usize),
    /// Non-negative integer request parameter.
    Param(ir::NonEmptyString),
    /// Minimum of two expressions.
    Min(Box<Self>, Box<Self>),
    /// Saturating addition.
    SaturatingAdd(Box<Self>, Box<Self>),
    /// Saturating subtraction.
    SaturatingSub(Box<Self>, Box<Self>),
}

/// Maximum arithmetic nodes accepted by one executable window expression.
pub const MAX_EXEC_USIZE_EXPR_NODES: usize = 64;

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum ExecUsizeExprSerde {
    Literal(usize),
    Param(ir::NonEmptyString),
    Min(Box<Self>, Box<Self>),
    SaturatingAdd(Box<Self>, Box<Self>),
    SaturatingSub(Box<Self>, Box<Self>),
}

impl From<ExecUsizeExprSerde> for ExecUsizeExpr {
    fn from(value: ExecUsizeExprSerde) -> Self {
        match value {
            ExecUsizeExprSerde::Literal(value) => Self::Literal(value),
            ExecUsizeExprSerde::Param(value) => Self::Param(value),
            ExecUsizeExprSerde::Min(left, right) => {
                Self::Min(Box::new((*left).into()), Box::new((*right).into()))
            }
            ExecUsizeExprSerde::SaturatingAdd(left, right) => {
                Self::SaturatingAdd(Box::new((*left).into()), Box::new((*right).into()))
            }
            ExecUsizeExprSerde::SaturatingSub(left, right) => {
                Self::SaturatingSub(Box::new((*left).into()), Box::new((*right).into()))
            }
        }
    }
}

impl<'de> Deserialize<'de> for ExecUsizeExpr {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let expression: Self = ExecUsizeExprSerde::deserialize(deserializer)?.into();
        if expression.node_count() > MAX_EXEC_USIZE_EXPR_NODES {
            return Err(D::Error::custom(format!(
                "executable usize expression exceeds {MAX_EXEC_USIZE_EXPR_NODES} nodes"
            )));
        }
        Ok(expression)
    }
}

impl ExecUsizeExpr {
    /// Construct a literal.
    pub const fn literal(value: usize) -> Self {
        Self::Literal(value)
    }

    /// Construct and simplify a minimum expression.
    pub fn min(left: Self, right: Self) -> Self {
        if left == right {
            return left;
        }
        match (&left, &right) {
            (Self::Literal(left), Self::Literal(right)) => Self::Literal((*left).min(*right)),
            (Self::Literal(0), _) | (_, Self::Literal(0)) => Self::Literal(0),
            _ => Self::Min(Box::new(left), Box::new(right)),
        }
    }

    /// Construct and simplify saturating addition.
    pub fn saturating_add(left: Self, right: Self) -> Self {
        match (&left, &right) {
            (Self::Literal(left), Self::Literal(right)) => {
                Self::Literal(left.saturating_add(*right))
            }
            (Self::Literal(0), _) => right,
            (_, Self::Literal(0)) => left,
            _ => Self::SaturatingAdd(Box::new(left), Box::new(right)),
        }
    }

    /// Construct and simplify saturating subtraction.
    pub fn saturating_sub(left: Self, right: Self) -> Self {
        if left == right {
            return Self::Literal(0);
        }
        match (&left, &right) {
            (Self::Literal(left), Self::Literal(right)) => {
                Self::Literal(left.saturating_sub(*right))
            }
            (Self::Literal(0), _) => Self::Literal(0),
            (_, Self::Literal(0)) => left,
            _ => Self::SaturatingSub(Box::new(left), Box::new(right)),
        }
    }

    /// Number of nodes in this expression.
    pub fn node_count(&self) -> usize {
        match self {
            Self::Literal(_) | Self::Param(_) => 1,
            Self::Min(left, right)
            | Self::SaturatingAdd(left, right)
            | Self::SaturatingSub(left, right) => 1usize
                .saturating_add(left.node_count())
                .saturating_add(right.node_count()),
        }
    }

    /// Evaluate using a caller-provided parameter resolver.
    pub fn evaluate<E>(
        &self,
        resolve: &mut impl FnMut(&ir::NonEmptyString) -> Result<usize, E>,
    ) -> Result<usize, E> {
        match self {
            Self::Literal(value) => Ok(*value),
            Self::Param(param) => resolve(param),
            Self::Min(left, right) => Ok(left.evaluate(resolve)?.min(right.evaluate(resolve)?)),
            Self::SaturatingAdd(left, right) => Ok(left
                .evaluate(resolve)?
                .saturating_add(right.evaluate(resolve)?)),
            Self::SaturatingSub(left, right) => Ok(left
                .evaluate(resolve)?
                .saturating_sub(right.evaluate(resolve)?)),
        }
    }
}

/// Canonical upper bound for a count.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecCountTake {
    /// Consume all matching rows.
    All,
    /// Consume at most the evaluated amount.
    AtMost(ExecUsizeExpr),
}

/// Canonical count window.
///
/// ```
/// use helix_planner::exec::{ExecCountTake, ExecCountWindowPlan, ExecUsizeExpr};
///
/// let window = ExecCountWindowPlan::identity()
///     .then_skip(ExecUsizeExpr::literal(100))
///     .then_limit(ExecUsizeExpr::literal(10));
/// assert_eq!(window.skip, ExecUsizeExpr::literal(100));
/// assert_eq!(window.take, ExecCountTake::AtMost(ExecUsizeExpr::literal(10)));
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecCountWindowPlan {
    /// Matches discarded before counting.
    pub skip: ExecUsizeExpr,
    /// Maximum counted matches.
    pub take: ExecCountTake,
}

impl ExecCountWindowPlan {
    /// Identity window.
    pub const fn identity() -> Self {
        Self {
            skip: ExecUsizeExpr::Literal(0),
            take: ExecCountTake::All,
        }
    }

    /// Append a limit using sequential stream semantics.
    pub fn then_limit(self, count: ExecUsizeExpr) -> Self {
        let take = match self.take {
            ExecCountTake::All => ExecCountTake::AtMost(count),
            ExecCountTake::AtMost(existing) => {
                ExecCountTake::AtMost(ExecUsizeExpr::min(existing, count))
            }
        };
        Self {
            skip: self.skip,
            take,
        }
    }

    /// Append a skip using sequential stream semantics.
    pub fn then_skip(self, count: ExecUsizeExpr) -> Self {
        match self.take {
            ExecCountTake::All => Self {
                skip: ExecUsizeExpr::saturating_add(self.skip, count),
                take: ExecCountTake::All,
            },
            ExecCountTake::AtMost(existing) => {
                let consumed = ExecUsizeExpr::min(existing.clone(), count);
                Self {
                    skip: ExecUsizeExpr::saturating_add(self.skip, consumed.clone()),
                    take: ExecCountTake::AtMost(ExecUsizeExpr::saturating_sub(existing, consumed)),
                }
            }
        }
    }

    /// Append a half-open range using sequential stream semantics.
    pub fn then_range(self, start: ExecUsizeExpr, end: ExecUsizeExpr) -> Self {
        self.then_skip(start.clone())
            .then_limit(ExecUsizeExpr::saturating_sub(end, start))
    }
}

impl Default for ExecCountWindowPlan {
    fn default() -> Self {
        Self::identity()
    }
}

/// Exact node non-unique equality bitmap program.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecNodeBitmapExpr {
    /// Read one bitmap row.
    PointRead {
        /// Proven non-unique index.
        index: ExecNodeNonUniqueEqualityIndex,
        /// Indexed property.
        key: catalog::ScopedPropertyKey,
        /// Indexed literal.
        value: ExecIndexedEqualityValue,
    },
    /// Read and union at least two bitmap rows with one multi-get.
    BatchedUnionRead {
        /// Proven non-unique index.
        index: ExecNodeNonUniqueEqualityIndex,
        /// Indexed property.
        key: catalog::ScopedPropertyKey,
        /// Planner-selected values in request order.
        values: ir::AtLeast<ExecIndexedEqualityValue, 2>,
    },
    /// Union children in encoded order.
    Union {
        /// First child.
        driver: Box<Self>,
        /// Remaining children.
        rest: ir::AtLeast<Self, 1>,
    },
    /// Intersect children in encoded order.
    Intersect {
        /// First child.
        driver: Box<Self>,
        /// Remaining children.
        rest: ir::AtLeast<Self, 1>,
    },
}

/// Exact edge non-unique equality bitmap program.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecEdgeBitmapExpr {
    /// Read one bitmap row.
    PointRead {
        /// Edge equality index.
        index: ExecEdgeNonUniqueEqualityIndex,
        /// Indexed property.
        key: catalog::ScopedPropertyKey,
        /// Indexed literal.
        value: ExecIndexedEqualityValue,
    },
    /// Read and union at least two bitmap rows with one multi-get.
    BatchedUnionRead {
        /// Edge equality index.
        index: ExecEdgeNonUniqueEqualityIndex,
        /// Indexed property.
        key: catalog::ScopedPropertyKey,
        /// Planner-selected values in request order.
        values: ir::AtLeast<ExecIndexedEqualityValue, 2>,
    },
    /// Union children in encoded order.
    Union {
        /// First child.
        driver: Box<Self>,
        /// Remaining children.
        rest: ir::AtLeast<Self, 1>,
    },
    /// Intersect children in encoded order.
    Intersect {
        /// First child.
        driver: Box<Self>,
        /// Remaining children.
        rest: ir::AtLeast<Self, 1>,
    },
}

/// Node bitmap count.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecNodeBitmapCountPlan {
    /// Exact bitmap expression.
    pub bitmap: ExecNodeBitmapExpr,
    /// Normalized count window.
    pub window: ExecCountWindowPlan,
}

/// Edge bitmap count.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecEdgeBitmapCountPlan {
    /// Exact bitmap expression.
    pub bitmap: ExecEdgeBitmapExpr,
    /// Normalized count window.
    pub window: ExecCountWindowPlan,
}

/// Exact unique-owner point read.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecNodeUniqueOwnerReadPlan {
    /// Proven unique index.
    pub index: ExecNodeUniqueEqualityIndex,
    /// Indexed property.
    pub key: catalog::ScopedPropertyKey,
    /// Indexed literal.
    pub value: ExecIndexedEqualityValue,
}

/// Exact authoritative verification of a unique node owner.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecNodeAuthoritativeVerificationPlan {
    /// Property expected on the authoritative node.
    pub key: catalog::ScopedPropertyKey,
    /// Value expected on the authoritative node.
    pub value: ExecIndexedEqualityValue,
}

/// Verified unique node count.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecNodeUniqueCountPlan {
    /// Owner lookup.
    pub lookup: ExecNodeUniqueOwnerReadPlan,
    /// Authoritative graph verification.
    pub verification: ExecNodeAuthoritativeVerificationPlan,
    /// Normalized count window.
    pub window: ExecCountWindowPlan,
}

/// Exact unique-owner point read of an edge index.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecEdgeUniqueOwnerReadPlan {
    /// Proven unique index.
    pub index: ExecEdgeUniqueEqualityIndex,
    /// Indexed property.
    pub key: catalog::ScopedPropertyKey,
    /// Indexed literal.
    pub value: ExecIndexedEqualityValue,
}

/// Exact authoritative verification of a unique edge owner.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecEdgeAuthoritativeVerificationPlan {
    /// Label and property expected on the authoritative edge.
    pub key: catalog::ScopedPropertyKey,
    /// Value expected on the authoritative edge.
    pub value: ExecIndexedEqualityValue,
}

/// Verified unique edge count.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecEdgeUniqueCountPlan {
    /// Owner lookup.
    pub lookup: ExecEdgeUniqueOwnerReadPlan,
    /// Authoritative graph verification.
    pub verification: ExecEdgeAuthoritativeVerificationPlan,
    /// Normalized count window.
    pub window: ExecCountWindowPlan,
}

/// Exact verified node range driver.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecNodeVerifiedRangeScanPlan {
    /// Logical index identity.
    pub index: catalog::NodeRangeIndexMeta,
    /// Property and selected physical direction.
    pub key: catalog::ScopedPropertyDirectionKey,
    /// Exact bounds.
    pub range: ir::IndexRange,
}

/// Exact verified edge range driver.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecEdgeVerifiedRangeScanPlan {
    /// Logical index identity.
    pub index: catalog::EdgeRangeIndexMeta,
    /// Property and selected physical direction.
    pub key: catalog::ScopedPropertyDirectionKey,
    /// Exact bounds.
    pub range: ir::IndexRange,
}

/// Bitmap membership program for a node range count.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecNodeRangeMembershipPlan {
    /// Accept every verified range match.
    All,
    /// Test bitmap filters in encoded order.
    BitmapFilters(ir::AtLeast<ExecNodeBitmapExpr, 1>),
}

/// Bitmap membership program for an edge range count.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecEdgeRangeMembershipPlan {
    /// Accept every verified range match.
    All,
    /// Test bitmap filters in encoded order.
    BitmapFilters(ir::AtLeast<ExecEdgeBitmapExpr, 1>),
}

/// Streaming verified node range count.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecNodeRangeCountPlan {
    /// Selected range driver.
    pub driver: ExecNodeVerifiedRangeScanPlan,
    /// Exact membership program.
    pub membership: ExecNodeRangeMembershipPlan,
    /// Normalized count window.
    pub window: ExecCountWindowPlan,
}

/// Streaming verified edge range count.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecEdgeRangeCountPlan {
    /// Selected range driver.
    pub driver: ExecEdgeVerifiedRangeScanPlan,
    /// Exact membership program.
    pub membership: ExecEdgeRangeMembershipPlan,
    /// Normalized count window.
    pub window: ExecCountWindowPlan,
}

/// Exact authoritative node scan predicate.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecNodeAuthoritativeScanPredicate {
    /// Property is absent or null on a node with the scoped label.
    NullEquality { key: catalog::ScopedPropertyKey },
    /// Evaluate a residual predicate authoritatively.
    Predicate(ir::PredicatePlan),
}

/// Exact authoritative edge scan predicate.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecEdgeAuthoritativeScanPredicate {
    /// Property is absent or null on an edge with the scoped label.
    NullEquality { key: catalog::ScopedPropertyKey },
    /// Evaluate a residual predicate authoritatively.
    Predicate(ir::PredicatePlan),
}

/// Authoritative node scan count.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecNodeScanCountPlan {
    /// Exact predicate.
    pub predicate: ExecNodeAuthoritativeScanPredicate,
    /// Normalized count window.
    pub window: ExecCountWindowPlan,
}

/// Authoritative edge scan count.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecEdgeScanCountPlan {
    /// Exact predicate.
    pub predicate: ExecEdgeAuthoritativeScanPredicate,
    /// Normalized count window.
    pub window: ExecCountWindowPlan,
}

/// Exact runtime input source.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecRuntimeInputPlan {
    /// Request parameter.
    Param(ir::NonEmptyString),
    /// Previously bound variable.
    Variable(ir::NonEmptyString),
}

/// Exact node vector-search source.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecNodeVectorSearchCountPlan {
    /// Search index key.
    pub key: catalog::NodeSearchIndexKey,
    /// Search execution identity.
    pub index: ir::SearchIndexPlan,
    /// Query vector.
    pub query_vector: ir::VectorQueryInputPlan,
    /// Search result limit.
    pub k: ir::SearchLimitPlan,
    /// Normalized count window.
    pub window: ExecCountWindowPlan,
}

/// Exact edge vector-search source.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecEdgeVectorSearchCountPlan {
    /// Search index key.
    pub key: catalog::EdgeSearchIndexKey,
    /// Search execution identity.
    pub index: ir::SearchIndexPlan,
    /// Query vector.
    pub query_vector: ir::VectorQueryInputPlan,
    /// Search result limit.
    pub k: ir::SearchLimitPlan,
    /// Normalized count window.
    pub window: ExecCountWindowPlan,
}

/// Exact node text-search source.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecNodeTextSearchCountPlan {
    /// Search index key.
    pub key: catalog::NodeSearchIndexKey,
    /// Search execution identity.
    pub index: ir::SearchIndexPlan,
    /// Query text.
    pub query_text: ir::TextQueryInputPlan,
    /// Search result limit.
    pub k: ir::SearchLimitPlan,
    /// Normalized count window.
    pub window: ExecCountWindowPlan,
}

/// Exact edge text-search source.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecEdgeTextSearchCountPlan {
    /// Search index key.
    pub key: catalog::EdgeSearchIndexKey,
    /// Search execution identity.
    pub index: ir::SearchIndexPlan,
    /// Query text.
    pub query_text: ir::TextQueryInputPlan,
    /// Search result limit.
    pub k: ir::SearchLimitPlan,
    /// Normalized count window.
    pub window: ExecCountWindowPlan,
}

/// Explicit exception permitting runtime equality classification for a node.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecNodeDynamicEqualityCountPlan {
    /// Catalog index metadata, including node uniqueness.
    pub index: catalog::NodeEqualityIndexMeta,
    /// Indexed property.
    pub key: catalog::ScopedPropertyKey,
    /// Genuinely late-bound parameter.
    pub param: ir::NonEmptyString,
    /// Normalized count window.
    pub window: ExecCountWindowPlan,
}

/// Explicit exception permitting runtime equality classification for an edge.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecEdgeDynamicEqualityCountPlan {
    /// Catalog index metadata.
    pub index: catalog::EdgeEqualityIndexMeta,
    /// Indexed property.
    pub key: catalog::ScopedPropertyKey,
    /// Genuinely late-bound parameter.
    pub param: ir::NonEmptyString,
    /// Normalized count window.
    pub window: ExecCountWindowPlan,
}

/// Bounded runtime equality-domain count for a node.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecNodeDynamicMembershipCountPlan {
    /// Catalog index metadata, including node uniqueness.
    pub index: catalog::NodeEqualityIndexMeta,
    /// Indexed property.
    pub key: catalog::ScopedPropertyKey,
    /// Runtime equality domain and index-union bound.
    pub values: ir::RuntimeEqualitySet,
    /// Normalized count window.
    pub window: ExecCountWindowPlan,
}

/// Bounded runtime equality-domain count for an edge.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecEdgeDynamicMembershipCountPlan {
    /// Catalog index metadata.
    pub index: catalog::EdgeEqualityIndexMeta,
    /// Indexed property.
    pub key: catalog::ScopedPropertyKey,
    /// Runtime equality domain and index-union bound.
    pub values: ir::RuntimeEqualitySet,
    /// Normalized count window.
    pub window: ExecCountWindowPlan,
}

/// Explicit row-distinct algorithm used by a count cursor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecCountDistinctPlan {
    /// Hash-based row identity set.
    HashRows,
    /// Adjacent deduplication over planner-proven identity ordering.
    OrderedRows,
}

/// Recursive, exactly ordered row cursor used when count still needs identity.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecCountCursorPlan {
    /// Statically empty cursor.
    EmptyRows,
    /// Rows supplied by the count step dependency.
    InputRows,
    /// Node equality bitmap IDs.
    NodeBitmap(ExecNodeBitmapExpr),
    /// Edge equality bitmap IDs.
    EdgeBitmap(ExecEdgeBitmapExpr),
    /// Verified unique node owner.
    NodeUnique {
        /// Owner lookup.
        lookup: ExecNodeUniqueOwnerReadPlan,
        /// Authoritative verification.
        verification: ExecNodeAuthoritativeVerificationPlan,
    },
    /// Verified unique node owners of several literals, read and verified
    /// in batched multi-gets, as a row read of the same literal set is.
    NodeUniqueBatch {
        /// The required unique index lane.
        index: ExecNodeUniqueEqualityIndex,
        /// One label-scoped property shared by every value.
        key: catalog::ScopedPropertyKey,
        /// Finite indexed literals; duplicates have set semantics.
        values: ir::AtLeast<ExecIndexedEqualityValue, 2>,
    },
    /// Verified unique edge owner.
    EdgeUnique {
        /// Owner lookup.
        lookup: ExecEdgeUniqueOwnerReadPlan,
        /// Authoritative verification.
        verification: ExecEdgeAuthoritativeVerificationPlan,
    },
    /// Verified unique edge owners of several literals, read and verified
    /// in batched multi-gets, as a row read of the same literal set is.
    EdgeUniqueBatch {
        /// The required unique index lane.
        index: ExecEdgeUniqueEqualityIndex,
        /// One label-scoped property shared by every value.
        key: catalog::ScopedPropertyKey,
        /// Finite indexed literals; duplicates have set semantics.
        values: ir::AtLeast<ExecIndexedEqualityValue, 2>,
    },
    /// Verified node range IDs.
    NodeRange(ExecNodeVerifiedRangeScanPlan),
    /// Verified edge range IDs.
    EdgeRange(ExecEdgeVerifiedRangeScanPlan),
    /// Authoritative node predicate scan.
    NodeAuthoritativeScan(ExecNodeAuthoritativeScanPredicate),
    /// Authoritative edge predicate scan.
    EdgeAuthoritativeScan(ExecEdgeAuthoritativeScanPredicate),
    /// Verified node point reads.
    NodePointReads(ir::ElementIds),
    /// Verified edge point reads.
    EdgePointReads(ir::ElementIds),
    /// Node runtime input.
    NodeRuntimeInput(ExecRuntimeInputPlan),
    /// Edge runtime input.
    EdgeRuntimeInput(ExecRuntimeInputPlan),
    /// Runtime rows whose element kind is intentionally unconstrained.
    RuntimeInput(ExecRuntimeInputPlan),
    /// Full node scan.
    NodeFullScan,
    /// Full edge scan.
    EdgeFullScan,
    /// Node label bitmap.
    NodeLabelBitmap(ir::NonEmptyString),
    /// Edge label bitmap.
    EdgeLabelBitmap(ir::NonEmptyString),
    /// Node vector-search rows.
    NodeVectorSearch {
        /// Search key.
        key: catalog::NodeSearchIndexKey,
        /// Search execution identity.
        index: ir::SearchIndexPlan,
        /// Query vector.
        query_vector: ir::VectorQueryInputPlan,
        /// Result limit.
        k: ir::SearchLimitPlan,
    },
    /// Edge vector-search rows.
    EdgeVectorSearch {
        /// Search key.
        key: catalog::EdgeSearchIndexKey,
        /// Search execution identity.
        index: ir::SearchIndexPlan,
        /// Query vector.
        query_vector: ir::VectorQueryInputPlan,
        /// Result limit.
        k: ir::SearchLimitPlan,
    },
    /// Node text-search rows.
    NodeTextSearch {
        /// Search key.
        key: catalog::NodeSearchIndexKey,
        /// Search execution identity.
        index: ir::SearchIndexPlan,
        /// Query text.
        query_text: ir::TextQueryInputPlan,
        /// Result limit.
        k: ir::SearchLimitPlan,
    },
    /// Edge text-search rows.
    EdgeTextSearch {
        /// Search key.
        key: catalog::EdgeSearchIndexKey,
        /// Search execution identity.
        index: ir::SearchIndexPlan,
        /// Query text.
        query_text: ir::TextQueryInputPlan,
        /// Result limit.
        k: ir::SearchLimitPlan,
    },
    /// Explicit node runtime equality dispatch exception.
    NodeDynamicEquality {
        /// Catalog index metadata.
        index: catalog::NodeEqualityIndexMeta,
        /// Indexed property.
        key: catalog::ScopedPropertyKey,
        /// Genuinely late-bound parameter.
        param: ir::NonEmptyString,
    },
    /// Explicit edge runtime equality dispatch exception.
    EdgeDynamicEquality {
        /// Catalog index metadata.
        index: catalog::EdgeEqualityIndexMeta,
        /// Indexed property.
        key: catalog::ScopedPropertyKey,
        /// Genuinely late-bound parameter.
        param: ir::NonEmptyString,
    },
    /// Bounded node runtime membership lookup.
    NodeDynamicMembership {
        /// Catalog index metadata.
        index: catalog::NodeEqualityIndexMeta,
        /// Indexed property.
        key: catalog::ScopedPropertyKey,
        /// Runtime equality domain and index-union bound.
        values: ir::RuntimeEqualitySet,
    },
    /// Bounded edge runtime membership lookup.
    EdgeDynamicMembership {
        /// Catalog index metadata.
        index: catalog::EdgeEqualityIndexMeta,
        /// Indexed property.
        key: catalog::ScopedPropertyKey,
        /// Runtime equality domain and index-union bound.
        values: ir::RuntimeEqualitySet,
    },
    /// Materialized row union in encoded child order.
    Union {
        /// First child.
        driver: Box<Self>,
        /// Remaining children.
        rest: ir::AtLeast<Self, 1>,
    },
    /// Materialized row intersection in encoded child order.
    Intersect {
        /// First child.
        driver: Box<Self>,
        /// Remaining children.
        rest: ir::AtLeast<Self, 1>,
    },
    /// Authoritative predicate filter.
    Filter {
        /// Input cursor.
        input: Box<Self>,
        /// Predicate.
        predicate: ir::PredicatePlan,
    },
    /// Row-preserving node secondary-index membership filter.
    IndexMembership {
        /// Input cursor.
        input: Box<Self>,
        /// Membership set, label, and fallback predicate.
        plan: Box<exec::ExecNodeIndexMembershipPlan>,
    },
    /// The rows of a node substring filter, as the row path's
    /// [`exec::ExecNodeAccessPlan::Substring`] returns them: the scope rows
    /// `residual` accepts, read through substring-index candidates when that
    /// costs less than verifying the scope, and verified either way.
    NodeSubstring {
        /// Rows considered.
        scope: exec::ExecNodeSubstringScope,
        /// Substring-index query every accepted row satisfies.
        query: ir::SubstringQueryPlan,
        /// Predicate every counted row satisfies.
        residual: ir::PredicatePlan,
    },
    /// The edge counterpart of [`Self::NodeSubstring`].
    EdgeSubstring {
        /// Rows considered.
        scope: exec::ExecEdgeSubstringScope,
        /// Substring-index query every accepted row satisfies.
        query: ir::SubstringQueryPlan,
        /// Predicate every counted row satisfies.
        residual: ir::PredicatePlan,
    },
    /// Row-preserving exact-text or regex filter.
    Grep {
        /// Input cursor.
        input: Box<Self>,
        /// Validated grep plan.
        plan: Box<ir::GrepPlan>,
    },
    /// Positioned canonical window that could not cross a semantic barrier.
    Window {
        /// Input cursor.
        input: Box<Self>,
        /// Window.
        window: ExecCountWindowPlan,
    },
    /// Required ordering that could not be proven irrelevant.
    Order {
        /// Input cursor.
        input: Box<Self>,
        /// Exact order plan.
        plan: ir::OrderPlan,
    },
    /// Graph expansion.
    Expand {
        /// Input cursor.
        input: Box<Self>,
        /// Exact expansion.
        plan: ir::ExpandPlan,
    },
    /// Restricted vector ranking.
    VectorSearch {
        /// Input cursor.
        input: Box<Self>,
        /// Exact restricted search.
        plan: Box<ir::RestrictedVectorSearchPlan>,
    },
    /// Restricted text ranking.
    TextSearch {
        /// Input cursor.
        input: Box<Self>,
        /// Exact restricted search.
        plan: Box<ir::RestrictedTextSearchPlan>,
    },
    /// Side-effect-free stream variable operation.
    Variable {
        /// Input cursor.
        input: Box<Self>,
        /// Exact variable operation.
        op: crate::logical::PureStreamVariableOp,
    },
    /// Explicit distinct algorithm.
    Distinct {
        /// Input cursor.
        input: Box<Self>,
        /// Selected algorithm.
        plan: ExecCountDistinctPlan,
    },
}

/// Streaming count over an exact recursive cursor.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecCountStreamPlan {
    /// Exact cursor program.
    pub cursor: ExecCountCursorPlan,
    /// Final normalized count window.
    pub window: ExecCountWindowPlan,
}

/// Fully physical count operation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecCountPlan {
    /// Final constant result. Windows have already been proven irrelevant or folded.
    Constant(usize),
    /// Node equality bitmap cardinality.
    NodeBitmap(ExecNodeBitmapCountPlan),
    /// Edge equality bitmap cardinality.
    EdgeBitmap(ExecEdgeBitmapCountPlan),
    /// Verified unique node owner cardinality.
    NodeUnique(ExecNodeUniqueCountPlan),
    /// Verified unique edge owner cardinality.
    EdgeUnique(ExecEdgeUniqueCountPlan),
    /// Streaming verified node range cardinality.
    NodeRange(ExecNodeRangeCountPlan),
    /// Streaming verified edge range cardinality.
    EdgeRange(ExecEdgeRangeCountPlan),
    /// Authoritative node scan cardinality.
    NodeAuthoritativeScan(ExecNodeScanCountPlan),
    /// Authoritative edge scan cardinality.
    EdgeAuthoritativeScan(ExecEdgeScanCountPlan),
    /// Verified static node point reads.
    NodePointReads {
        /// Unique IDs in planner order.
        ids: ir::ElementIds,
        /// Normalized count window.
        window: ExecCountWindowPlan,
    },
    /// Verified static edge point reads.
    EdgePointReads {
        /// Unique IDs in planner order.
        ids: ir::ElementIds,
        /// Normalized count window.
        window: ExecCountWindowPlan,
    },
    /// Node IDs supplied at runtime.
    NodeRuntimeInput {
        /// Exact runtime source.
        input: ExecRuntimeInputPlan,
        /// Normalized count window.
        window: ExecCountWindowPlan,
    },
    /// Edge IDs supplied at runtime.
    EdgeRuntimeInput {
        /// Exact runtime source.
        input: ExecRuntimeInputPlan,
        /// Normalized count window.
        window: ExecCountWindowPlan,
    },
    /// Rows supplied directly by a request parameter or materialized variable.
    RuntimeInput {
        /// Exact runtime source.
        input: ExecRuntimeInputPlan,
        /// Normalized count window.
        window: ExecCountWindowPlan,
    },
    /// Full authoritative node scan.
    NodeFullScan { window: ExecCountWindowPlan },
    /// Full authoritative edge scan.
    EdgeFullScan { window: ExecCountWindowPlan },
    /// Node label bitmap cardinality.
    NodeLabelBitmap {
        /// Label.
        label: ir::NonEmptyString,
        /// Normalized count window.
        window: ExecCountWindowPlan,
    },
    /// Edge label bitmap cardinality.
    EdgeLabelBitmap {
        /// Label.
        label: ir::NonEmptyString,
        /// Normalized count window.
        window: ExecCountWindowPlan,
    },
    /// Node vector search cardinality.
    NodeVectorSearch(ExecNodeVectorSearchCountPlan),
    /// Edge vector search cardinality.
    EdgeVectorSearch(ExecEdgeVectorSearchCountPlan),
    /// Node text search cardinality.
    NodeTextSearch(ExecNodeTextSearchCountPlan),
    /// Edge text search cardinality.
    EdgeTextSearch(ExecEdgeTextSearchCountPlan),
    /// Explicit node runtime equality dispatch exception.
    NodeDynamicEquality(ExecNodeDynamicEqualityCountPlan),
    /// Explicit edge runtime equality dispatch exception.
    EdgeDynamicEquality(ExecEdgeDynamicEqualityCountPlan),
    /// Bounded node runtime membership dispatch.
    NodeDynamicMembership(ExecNodeDynamicMembershipCountPlan),
    /// Bounded edge runtime membership dispatch.
    EdgeDynamicMembership(ExecEdgeDynamicMembershipCountPlan),
    /// Recursive exact cursor fallback for identity-sensitive pipelines and sets.
    Stream(ExecCountStreamPlan),
    /// Count rows emitted by a preserved effect barrier.
    InputRows { window: ExecCountWindowPlan },
    /// Count scalar items emitted by a nested scalar terminal.
    InputScalars { window: ExecCountWindowPlan },
}

/// Runtime input shape required by an exact count program.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecCountDependency {
    /// The count program performs all reads itself.
    Direct,
    /// The count program consumes rows from exactly one selected dependency.
    Rows,
    /// The count program consumes scalar items from exactly one selected dependency.
    Scalars,
}

/// Invalid dependency shape encoded by a recursive count cursor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecCountDependencyError {
    /// More than one cursor leaf requested dependency rows.
    MultipleRowInputs,
}

/// Invalid cross-field state in an executable count program.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecCountValidationError {
    /// The recursive cursor requested its one row dependency more than once.
    MultipleRowInputs,
    /// A window arithmetic expression exceeds its executable size bound.
    WindowExpressionTooLarge,
    /// Unique lookup and authoritative verification describe different values.
    UniqueVerificationMismatch,
}

impl ExecCountPlan {
    /// Validate recursive dependency, window, and verification invariants.
    pub fn validate(&self) -> Result<(), ExecCountValidationError> {
        self.validated_dependency().map(|_| ())
    }

    /// Validate every invariant and return the exact selected dependency contract.
    pub fn validated_dependency(&self) -> Result<ExecCountDependency, ExecCountValidationError> {
        let dependency = self
            .dependency()
            .map_err(|_| ExecCountValidationError::MultipleRowInputs)?;
        validate_count_plan(self)?;
        Ok(dependency)
    }

    /// Validate and return the exact selected dependency contract.
    pub fn dependency(&self) -> Result<ExecCountDependency, ExecCountDependencyError> {
        match self {
            Self::InputRows { .. } => Ok(ExecCountDependency::Rows),
            Self::InputScalars { .. } => Ok(ExecCountDependency::Scalars),
            Self::Stream(plan) => Ok(if cursor_row_input_count(&plan.cursor)? == 0 {
                ExecCountDependency::Direct
            } else {
                ExecCountDependency::Rows
            }),
            Self::Constant(_)
            | Self::NodeBitmap(_)
            | Self::EdgeBitmap(_)
            | Self::NodeUnique(_)
            | Self::EdgeUnique(_)
            | Self::NodeRange(_)
            | Self::EdgeRange(_)
            | Self::NodeAuthoritativeScan(_)
            | Self::EdgeAuthoritativeScan(_)
            | Self::NodePointReads { .. }
            | Self::EdgePointReads { .. }
            | Self::NodeRuntimeInput { .. }
            | Self::EdgeRuntimeInput { .. }
            | Self::RuntimeInput { .. }
            | Self::NodeFullScan { .. }
            | Self::EdgeFullScan { .. }
            | Self::NodeLabelBitmap { .. }
            | Self::EdgeLabelBitmap { .. }
            | Self::NodeVectorSearch(_)
            | Self::EdgeVectorSearch(_)
            | Self::NodeTextSearch(_)
            | Self::EdgeTextSearch(_)
            | Self::NodeDynamicEquality(_)
            | Self::EdgeDynamicEquality(_)
            | Self::NodeDynamicMembership(_)
            | Self::EdgeDynamicMembership(_) => Ok(ExecCountDependency::Direct),
        }
    }
}

fn validate_count_plan(plan: &ExecCountPlan) -> Result<(), ExecCountValidationError> {
    match plan {
        ExecCountPlan::Constant(_) => Ok(()),
        ExecCountPlan::NodeBitmap(plan) => validate_window(&plan.window),
        ExecCountPlan::EdgeBitmap(plan) => validate_window(&plan.window),
        ExecCountPlan::NodeUnique(plan) => {
            if plan.lookup.key != plan.verification.key
                || plan.lookup.value != plan.verification.value
            {
                return Err(ExecCountValidationError::UniqueVerificationMismatch);
            }
            validate_window(&plan.window)
        }
        ExecCountPlan::EdgeUnique(plan) => {
            if plan.lookup.key != plan.verification.key
                || plan.lookup.value != plan.verification.value
            {
                return Err(ExecCountValidationError::UniqueVerificationMismatch);
            }
            validate_window(&plan.window)
        }
        ExecCountPlan::NodeRange(plan) => validate_window(&plan.window),
        ExecCountPlan::EdgeRange(plan) => validate_window(&plan.window),
        ExecCountPlan::NodeAuthoritativeScan(plan) => validate_window(&plan.window),
        ExecCountPlan::EdgeAuthoritativeScan(plan) => validate_window(&plan.window),
        ExecCountPlan::NodePointReads { window, .. }
        | ExecCountPlan::EdgePointReads { window, .. }
        | ExecCountPlan::NodeRuntimeInput { window, .. }
        | ExecCountPlan::EdgeRuntimeInput { window, .. }
        | ExecCountPlan::RuntimeInput { window, .. }
        | ExecCountPlan::NodeFullScan { window }
        | ExecCountPlan::EdgeFullScan { window }
        | ExecCountPlan::NodeLabelBitmap { window, .. }
        | ExecCountPlan::EdgeLabelBitmap { window, .. }
        | ExecCountPlan::InputRows { window }
        | ExecCountPlan::InputScalars { window } => validate_window(window),
        ExecCountPlan::NodeVectorSearch(plan) => validate_window(&plan.window),
        ExecCountPlan::EdgeVectorSearch(plan) => validate_window(&plan.window),
        ExecCountPlan::NodeTextSearch(plan) => validate_window(&plan.window),
        ExecCountPlan::EdgeTextSearch(plan) => validate_window(&plan.window),
        ExecCountPlan::NodeDynamicEquality(plan) => validate_window(&plan.window),
        ExecCountPlan::EdgeDynamicEquality(plan) => validate_window(&plan.window),
        ExecCountPlan::NodeDynamicMembership(plan) => validate_window(&plan.window),
        ExecCountPlan::EdgeDynamicMembership(plan) => validate_window(&plan.window),
        ExecCountPlan::Stream(plan) => {
            validate_cursor(&plan.cursor)?;
            validate_window(&plan.window)
        }
    }
}

fn validate_cursor(cursor: &ExecCountCursorPlan) -> Result<(), ExecCountValidationError> {
    match cursor {
        ExecCountCursorPlan::NodeUnique {
            lookup,
            verification,
        } if lookup.key != verification.key || lookup.value != verification.value => {
            Err(ExecCountValidationError::UniqueVerificationMismatch)
        }
        ExecCountCursorPlan::EdgeUnique {
            lookup,
            verification,
        } if lookup.key != verification.key || lookup.value != verification.value => {
            Err(ExecCountValidationError::UniqueVerificationMismatch)
        }
        ExecCountCursorPlan::Union { driver, rest }
        | ExecCountCursorPlan::Intersect { driver, rest } => {
            validate_cursor(driver)?;
            rest.iter().try_for_each(validate_cursor)
        }
        ExecCountCursorPlan::Filter { input, .. }
        | ExecCountCursorPlan::IndexMembership { input, .. }
        | ExecCountCursorPlan::Grep { input, .. }
        | ExecCountCursorPlan::Order { input, .. }
        | ExecCountCursorPlan::Expand { input, .. }
        | ExecCountCursorPlan::VectorSearch { input, .. }
        | ExecCountCursorPlan::TextSearch { input, .. }
        | ExecCountCursorPlan::Variable { input, .. }
        | ExecCountCursorPlan::Distinct { input, .. } => validate_cursor(input),
        ExecCountCursorPlan::Window { input, window } => {
            validate_cursor(input)?;
            validate_window(window)
        }
        ExecCountCursorPlan::EmptyRows
        | ExecCountCursorPlan::InputRows
        | ExecCountCursorPlan::NodeBitmap(_)
        | ExecCountCursorPlan::EdgeBitmap(_)
        | ExecCountCursorPlan::NodeUnique { .. }
        | ExecCountCursorPlan::NodeUniqueBatch { .. }
        | ExecCountCursorPlan::EdgeUnique { .. }
        | ExecCountCursorPlan::EdgeUniqueBatch { .. }
        | ExecCountCursorPlan::NodeRange(_)
        | ExecCountCursorPlan::EdgeRange(_)
        | ExecCountCursorPlan::NodeAuthoritativeScan(_)
        | ExecCountCursorPlan::EdgeAuthoritativeScan(_)
        | ExecCountCursorPlan::NodePointReads(_)
        | ExecCountCursorPlan::EdgePointReads(_)
        | ExecCountCursorPlan::NodeRuntimeInput(_)
        | ExecCountCursorPlan::EdgeRuntimeInput(_)
        | ExecCountCursorPlan::RuntimeInput(_)
        | ExecCountCursorPlan::NodeFullScan
        | ExecCountCursorPlan::EdgeFullScan
        | ExecCountCursorPlan::NodeLabelBitmap(_)
        | ExecCountCursorPlan::EdgeLabelBitmap(_)
        | ExecCountCursorPlan::NodeVectorSearch { .. }
        | ExecCountCursorPlan::EdgeVectorSearch { .. }
        | ExecCountCursorPlan::NodeTextSearch { .. }
        | ExecCountCursorPlan::EdgeTextSearch { .. }
        | ExecCountCursorPlan::NodeDynamicEquality { .. }
        | ExecCountCursorPlan::EdgeDynamicEquality { .. }
        | ExecCountCursorPlan::NodeDynamicMembership { .. }
        | ExecCountCursorPlan::EdgeDynamicMembership { .. }
        | ExecCountCursorPlan::NodeSubstring { .. }
        | ExecCountCursorPlan::EdgeSubstring { .. } => Ok(()),
    }
}

fn validate_window(window: &ExecCountWindowPlan) -> Result<(), ExecCountValidationError> {
    if window.skip.node_count() > MAX_EXEC_USIZE_EXPR_NODES
        || matches!(
            &window.take,
            ExecCountTake::AtMost(take) if take.node_count() > MAX_EXEC_USIZE_EXPR_NODES
        )
    {
        return Err(ExecCountValidationError::WindowExpressionTooLarge);
    }
    Ok(())
}

fn cursor_row_input_count(cursor: &ExecCountCursorPlan) -> Result<usize, ExecCountDependencyError> {
    let count = match cursor {
        ExecCountCursorPlan::InputRows => 1,
        ExecCountCursorPlan::Union { driver, rest }
        | ExecCountCursorPlan::Intersect { driver, rest } => {
            let mut count = cursor_row_input_count(driver)?;
            for child in rest {
                count = count.saturating_add(cursor_row_input_count(child)?);
                if count > 1 {
                    return Err(ExecCountDependencyError::MultipleRowInputs);
                }
            }
            count
        }
        ExecCountCursorPlan::Filter { input, .. }
        | ExecCountCursorPlan::IndexMembership { input, .. }
        | ExecCountCursorPlan::Grep { input, .. }
        | ExecCountCursorPlan::Window { input, .. }
        | ExecCountCursorPlan::Order { input, .. }
        | ExecCountCursorPlan::Expand { input, .. }
        | ExecCountCursorPlan::VectorSearch { input, .. }
        | ExecCountCursorPlan::TextSearch { input, .. }
        | ExecCountCursorPlan::Variable { input, .. }
        | ExecCountCursorPlan::Distinct { input, .. } => cursor_row_input_count(input)?,
        ExecCountCursorPlan::EmptyRows
        | ExecCountCursorPlan::NodeBitmap(_)
        | ExecCountCursorPlan::EdgeBitmap(_)
        | ExecCountCursorPlan::NodeUnique { .. }
        | ExecCountCursorPlan::NodeUniqueBatch { .. }
        | ExecCountCursorPlan::EdgeUnique { .. }
        | ExecCountCursorPlan::EdgeUniqueBatch { .. }
        | ExecCountCursorPlan::NodeRange(_)
        | ExecCountCursorPlan::EdgeRange(_)
        | ExecCountCursorPlan::NodeAuthoritativeScan(_)
        | ExecCountCursorPlan::EdgeAuthoritativeScan(_)
        | ExecCountCursorPlan::NodePointReads(_)
        | ExecCountCursorPlan::EdgePointReads(_)
        | ExecCountCursorPlan::NodeRuntimeInput(_)
        | ExecCountCursorPlan::EdgeRuntimeInput(_)
        | ExecCountCursorPlan::RuntimeInput(_)
        | ExecCountCursorPlan::NodeFullScan
        | ExecCountCursorPlan::EdgeFullScan
        | ExecCountCursorPlan::NodeLabelBitmap(_)
        | ExecCountCursorPlan::EdgeLabelBitmap(_)
        | ExecCountCursorPlan::NodeVectorSearch { .. }
        | ExecCountCursorPlan::EdgeVectorSearch { .. }
        | ExecCountCursorPlan::NodeTextSearch { .. }
        | ExecCountCursorPlan::EdgeTextSearch { .. }
        | ExecCountCursorPlan::NodeDynamicEquality { .. }
        | ExecCountCursorPlan::EdgeDynamicEquality { .. }
        | ExecCountCursorPlan::NodeDynamicMembership { .. }
        | ExecCountCursorPlan::EdgeDynamicMembership { .. }
        | ExecCountCursorPlan::NodeSubstring { .. }
        | ExecCountCursorPlan::EdgeSubstring { .. } => 0,
    };
    Ok(count)
}

#[cfg(test)]
mod tests;
