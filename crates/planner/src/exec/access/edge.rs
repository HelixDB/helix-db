use serde::{Deserialize, Serialize};

use crate::{catalog, exec, ir};

/// Native executable edge access.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecEdgeAccessPlan {
    /// Known empty edge stream.
    Empty,
    /// Runtime parameter edge IDs.
    FromParam { param: ir::NonEmptyString },
    /// Variable edge set.
    FromVar { variable: ir::NonEmptyString },
    /// Full edge scan.
    AllScan,
    /// Label scan.
    LabelScan { label: ir::NonEmptyString },
    /// Exact non-unique equality bitmap program.
    Bitmap {
        /// Planner-selected bitmap primitive tree.
        bitmap: exec::ExecEdgeBitmapExpr,
    },
    /// Exact unique-owner lookup followed by authoritative verification.
    Unique {
        /// Planner-selected unique owner point read.
        lookup: exec::ExecEdgeUniqueOwnerReadPlan,
        /// Required authoritative verification.
        verification: exec::ExecEdgeAuthoritativeVerificationPlan,
    },
    /// Exact authoritative equality scan.
    AuthoritativeScan {
        /// Predicate applied to authoritative graph rows.
        predicate: exec::ExecEdgeAuthoritativeScanPredicate,
    },
    /// Explicit runtime equality classifier exception.
    DynamicEquality {
        /// Logical index metadata used to validate the runtime branch.
        index: catalog::EdgeEqualityIndexMeta,
        /// Indexed property key.
        key: catalog::ScopedPropertyKey,
        /// Genuinely late-bound parameter.
        param: ir::NonEmptyString,
    },
    /// Bounded runtime equality-domain lookup with authoritative fallback.
    DynamicMembership {
        /// Logical index metadata used to validate indexed runtime branches.
        index: catalog::EdgeEqualityIndexMeta,
        /// Indexed property key.
        key: catalog::ScopedPropertyKey,
        /// Genuinely late-bound equality domain and its index-union bound.
        values: ir::RuntimeEqualitySet,
    },
    /// Edge range-index scan.
    RangeIndex {
        /// Index metadata.
        index: catalog::EdgeRangeIndexMeta,
        /// Indexed property key and direction.
        key: catalog::ScopedPropertyDirectionKey,
        /// Range bounds.
        range: ir::IndexRange,
        /// Traversal within the physical lane.
        #[serde(default)]
        iteration: ir::RangeScanIteration,
    },
    /// Rows of `scope` ordered by a range index, including rows missing the
    /// indexed property in full `ORDER BY` total order.
    OrderedRange {
        /// Index metadata.
        index: catalog::EdgeRangeIndexMeta,
        /// Indexed property key and direction.
        key: catalog::ScopedPropertyDirectionKey,
        /// Traversal within the physical lane.
        #[serde(default)]
        iteration: ir::RangeScanIteration,
        /// Label-scoped rows ordered by the index.
        scope: ExecEdgeOrderedRangeScope,
    },
    /// V2-aware secondary-ID set evaluated before row materialization.
    SecondarySet {
        /// Logical secondary-index set contract.
        set: ExecEdgeSecondarySetPlan,
    },
    /// Edge vector search.
    VectorSearch {
        /// Search key.
        key: catalog::EdgeSearchIndexKey,
        /// Search index execution plan.
        index: ir::SearchIndexPlan,
        /// Query vector.
        query_vector: ir::VectorQueryInputPlan,
        /// Result count.
        k: ir::SearchLimitPlan,
    },
    /// Edge text search.
    TextSearch {
        /// Search key.
        key: catalog::EdgeSearchIndexKey,
        /// Search index execution plan.
        index: ir::SearchIndexPlan,
        /// Query text.
        query_text: ir::TextQueryInputPlan,
        /// Result count.
        k: ir::SearchLimitPlan,
    },
    /// Edge reciprocal rank fusion of one vector and one text search,
    /// ordered `$rrf_score` descending, `$id` ascending.
    HybridSearch {
        /// Validated hybrid search plan.
        plan: Box<ir::HybridSearchPlan>,
    },
    /// The rows of `scope` that `residual` accepts, in ascending ID order,
    /// as `ScanThenFilter` over the scope returns them. The database reads
    /// substring-index candidates for `query` when that costs less than
    /// verifying the scope, and verifies every row it returns either way.
    Substring {
        /// Rows considered.
        scope: ExecEdgeSubstringScope,
        /// Substring-index query every accepted row satisfies.
        query: ir::SubstringQueryPlan,
        /// Predicate every returned row satisfies.
        residual: ir::PredicatePlan,
    },
}

/// Rows an ordered range scan over an edge label draws from.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecEdgeOrderedRangeScope {
    /// Every edge with the label.
    Label(ir::NonEmptyString),
    /// A secondary-index set on the label.
    Set(ExecEdgeSecondarySetPlan),
}

impl ExecEdgeOrderedRangeScope {
    /// Build the executable scope for an ordered range scan.
    pub(crate) fn of(scope: &ir::EdgeAccessPlan) -> Self {
        match scope {
            ir::EdgeAccessPlan::LabelScan { label } => Self::Label(label.clone()),
            scope => Self::Set(
                exec::edge_secondary_set(scope)
                    .expect("an ordered range scope is a label scan or an index-only set"),
            ),
        }
    }
}

/// Rows a edge substring filter draws its candidates from.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecEdgeSubstringScope {
    /// Every edge with the label.
    Label(ir::NonEmptyString),
    /// An unordered index-only set of one label.
    Set(ExecEdgeSecondarySetPlan),
}

impl ExecEdgeSubstringScope {
    /// The scope of a substring filter over `scope`, which
    /// [`ir::SubstringScope`] admits only as a label scan or an unordered
    /// index-only set.
    pub(crate) fn of(scope: &ir::EdgeAccessPlan) -> Self {
        match scope {
            ir::EdgeAccessPlan::LabelScan { label } => Self::Label(label.clone()),
            scope => Self::Set(
                exec::edge_secondary_set(scope)
                    .expect("a substring scope is a label scan or an index-only set"),
            ),
        }
    }
}

impl ExecEdgeAccessPlan {
    /// Classify one logical equality into an exact executable row-access primitive.
    pub fn exact_equality(
        index: catalog::EdgeEqualityIndexMeta,
        key: catalog::ScopedPropertyKey,
        value: ir::IndexValue,
    ) -> Self {
        exact_edge_equality(index, key, value).into()
    }
}

pub(in crate::exec) enum ExecEdgeEqualityAccessPlan {
    Empty,
    Bitmap(exec::ExecEdgeBitmapExpr),
    Unique {
        lookup: exec::ExecEdgeUniqueOwnerReadPlan,
        verification: exec::ExecEdgeAuthoritativeVerificationPlan,
    },
    AuthoritativeScan(exec::ExecEdgeAuthoritativeScanPredicate),
    DynamicEquality {
        index: catalog::EdgeEqualityIndexMeta,
        key: catalog::ScopedPropertyKey,
        param: ir::NonEmptyString,
    },
    DynamicMembership {
        index: catalog::EdgeEqualityIndexMeta,
        key: catalog::ScopedPropertyKey,
        values: ir::RuntimeEqualitySet,
    },
    /// A literal set: batched indexed members, and label rows for null.
    Set(ExecEdgeSecondarySetPlan),
}

pub(in crate::exec) fn exact_edge_equality(
    index: catalog::EdgeEqualityIndexMeta,
    key: catalog::ScopedPropertyKey,
    value: ir::IndexValue,
) -> ExecEdgeEqualityAccessPlan {
    match value {
        ir::IndexValue::Literal(value) => match value.semantics() {
            ir::LiteralEqualityIndexValueSemantics::Indexed => {
                let value = exec::ExecIndexedEqualityValue::try_from(value)
                    .expect("indexed equality semantics produce an executable value");
                match index.uniqueness {
                    catalog::IndexUniqueness::Unique => ExecEdgeEqualityAccessPlan::Unique {
                        lookup: exec::ExecEdgeUniqueOwnerReadPlan {
                            index: exec::ExecEdgeUniqueEqualityIndex::try_from(index)
                                .expect("unique metadata produces a unique executable index"),
                            key: key.clone(),
                            value: value.clone(),
                        },
                        verification: exec::ExecEdgeAuthoritativeVerificationPlan { key, value },
                    },
                    catalog::IndexUniqueness::NonUnique => {
                        ExecEdgeEqualityAccessPlan::Bitmap(exec::ExecEdgeBitmapExpr::PointRead {
                            index: exec::ExecEdgeNonUniqueEqualityIndex::try_from(index).expect(
                                "non-unique metadata produces a non-unique executable index",
                            ),
                            key,
                            value,
                        })
                    }
                }
            }
            ir::LiteralEqualityIndexValueSemantics::AuthoritativeNull => {
                ExecEdgeEqualityAccessPlan::AuthoritativeScan(
                    exec::ExecEdgeAuthoritativeScanPredicate::NullEquality { key },
                )
            }
            ir::LiteralEqualityIndexValueSemantics::NonReflexive => {
                ExecEdgeEqualityAccessPlan::Empty
            }
        },
        ir::IndexValue::Param(param) => {
            ExecEdgeEqualityAccessPlan::DynamicEquality { index, key, param }
        }
        ir::IndexValue::ParamSet(values) => {
            ExecEdgeEqualityAccessPlan::DynamicMembership { index, key, values }
        }
        ir::IndexValue::LiteralSet(values) => {
            ExecEdgeEqualityAccessPlan::Set(ExecEdgeSecondarySetPlan::exact_equalities(
                index,
                key,
                ir::AtLeast::try_from_vec(
                    values.into_iter().map(ir::IndexValue::Literal).collect(),
                )
                .expect("a literal set holds at least two values"),
            ))
        }
    }
}

impl From<ExecEdgeEqualityAccessPlan> for ExecEdgeSecondarySetPlan {
    fn from(plan: ExecEdgeEqualityAccessPlan) -> Self {
        match plan {
            ExecEdgeEqualityAccessPlan::Empty => Self::Empty,
            ExecEdgeEqualityAccessPlan::Bitmap(bitmap) => Self::Bitmap(bitmap),
            ExecEdgeEqualityAccessPlan::Unique {
                lookup,
                verification,
            } => Self::Unique {
                lookup,
                verification,
            },
            ExecEdgeEqualityAccessPlan::AuthoritativeScan(predicate) => {
                Self::AuthoritativeScan(predicate)
            }
            ExecEdgeEqualityAccessPlan::DynamicEquality { index, key, param } => {
                Self::DynamicEquality { index, key, param }
            }
            ExecEdgeEqualityAccessPlan::DynamicMembership { index, key, values } => {
                Self::DynamicMembership { index, key, values }
            }
            ExecEdgeEqualityAccessPlan::Set(set) => set,
        }
    }
}

impl From<ExecEdgeEqualityAccessPlan> for ExecEdgeAccessPlan {
    fn from(plan: ExecEdgeEqualityAccessPlan) -> Self {
        match plan {
            ExecEdgeEqualityAccessPlan::Empty => Self::Empty,
            ExecEdgeEqualityAccessPlan::Bitmap(bitmap) => Self::Bitmap { bitmap },
            ExecEdgeEqualityAccessPlan::Unique {
                lookup,
                verification,
            } => Self::Unique {
                lookup,
                verification,
            },
            ExecEdgeEqualityAccessPlan::AuthoritativeScan(predicate) => {
                Self::AuthoritativeScan { predicate }
            }
            ExecEdgeEqualityAccessPlan::DynamicEquality { index, key, param } => {
                Self::DynamicEquality { index, key, param }
            }
            ExecEdgeEqualityAccessPlan::DynamicMembership { index, key, values } => {
                Self::DynamicMembership { index, key, values }
            }
            ExecEdgeEqualityAccessPlan::Set(set) => Self::SecondarySet { set },
        }
    }
}

/// Executable edge range leaf used directly or as an ordered intersection driver.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecEdgeSecondaryRangePlan {
    /// Logical index metadata.
    pub index: catalog::EdgeRangeIndexMeta,
    /// Indexed property and physical direction capability.
    pub key: catalog::ScopedPropertyDirectionKey,
    /// Logical range bounds.
    pub range: ir::IndexRange,
    /// Traversal within the physical lane.
    #[serde(default)]
    pub iteration: ir::RangeScanIteration,
}

impl ExecEdgeSecondaryRangePlan {
    /// How an ordered intersection driven by `driver` reads this range as
    /// one of its filters; see [`super::ExecNodeSecondaryRangePlan::read_as_filter`].
    pub fn read_as_filter(&self, driver: &Self, limited: bool) -> super::RangeFilterRead {
        if self.key.label != driver.key.label {
            return super::RangeFilterRead::Set;
        }
        match (limited, self.range.width() >= driver.range.width()) {
            (false, _) => super::RangeFilterRead::Raced,
            (true, true) => super::RangeFilterRead::PerDriverRow,
            (true, false) => super::RangeFilterRead::Set,
        }
    }
}

/// V2-aware edge secondary-ID set.
///
/// The database resolves physical index ownership and generation from the
/// request-authorized Active catalog at execution time.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecEdgeSecondarySetPlan {
    /// Statically empty set, including non-reflexive NaN equality.
    Empty,
    /// Exact non-unique equality bitmap program.
    Bitmap(exec::ExecEdgeBitmapExpr),
    /// Same-index unique owner multi-get with authoritative verification in
    /// the request snapshot. Null and non-reflexive values cannot enter it.
    UniqueUnion {
        /// The required unique index lane.
        index: exec::ExecEdgeUniqueEqualityIndex,
        /// One label-scoped property shared by every value.
        key: catalog::ScopedPropertyKey,
        /// Finite indexed literals; duplicates have set semantics.
        values: ir::AtLeast<exec::ExecIndexedEqualityValue, 2>,
    },
    /// Exact unique-owner lookup and verification.
    Unique {
        /// Planner-selected owner read.
        lookup: exec::ExecEdgeUniqueOwnerReadPlan,
        /// Required authoritative verification.
        verification: exec::ExecEdgeAuthoritativeVerificationPlan,
    },
    /// Exact authoritative scan.
    AuthoritativeScan(exec::ExecEdgeAuthoritativeScanPredicate),
    /// Explicit runtime equality classifier exception.
    DynamicEquality {
        /// Logical index metadata.
        index: catalog::EdgeEqualityIndexMeta,
        /// Indexed property.
        key: catalog::ScopedPropertyKey,
        /// Genuinely late-bound parameter.
        param: ir::NonEmptyString,
    },
    /// Bounded runtime equality domain with authoritative fallback.
    DynamicMembership {
        /// Logical index metadata.
        index: catalog::EdgeEqualityIndexMeta,
        /// Indexed property.
        key: catalog::ScopedPropertyKey,
        /// Runtime domain and index-union bound.
        values: ir::RuntimeEqualitySet,
    },
    /// Generation-qualified range scan resolved by the database.
    Range(ExecEdgeSecondaryRangePlan),
    /// Set intersection in planner-selected evaluation order.
    Intersect {
        /// First child executed.
        driver: Box<ExecEdgeSecondarySetPlan>,
        /// Remaining children in exact order.
        rest: ir::AtLeast<ExecEdgeSecondarySetPlan, 1>,
    },
    /// Set union in planner-selected evaluation order.
    Union {
        /// First child executed.
        driver: Box<ExecEdgeSecondarySetPlan>,
        /// Remaining children in exact order.
        rest: ir::AtLeast<ExecEdgeSecondarySetPlan, 1>,
    },
    /// Range-ordered intersection with post-filter limit semantics.
    ///
    /// Each range filter is read as [`ExecEdgeSecondaryRangePlan::read_as_filter`]
    /// says; the other filters are resolved before the scan.
    OrderedIntersect {
        /// Range scan that defines result order.
        driver: ExecEdgeSecondaryRangePlan,
        /// Non-empty secondary filters applied to driver IDs.
        filters: ir::AtLeast<ExecEdgeSecondarySetPlan, 1>,
    },
}

impl ExecEdgeSecondarySetPlan {
    /// Classify one or more same-index logical equalities into exact set primitives.
    ///
    /// Indexed literals share one batched read: non-unique point reads become
    /// one `BatchedUnionRead` and unique owner reads one `UniqueUnion`, each
    /// in the place of its first member. Other members (null, runtime
    /// parameters) stay separate union children, and non-reflexive members
    /// are dropped.
    ///
    /// ```
    /// use helix_ast::value::PropertyValue;
    /// use helix_planner::{catalog, exec, ir};
    ///
    /// let index = catalog::EdgeEqualityIndexMeta::new(ir::NonEmptyString::new("paid").unwrap())
    ///     .with_uniqueness(catalog::IndexUniqueness::Unique);
    /// let key = catalog::ScopedPropertyKey::try_new("PAID", "event_id").unwrap();
    /// let literal = |value: &str| {
    ///     ir::IndexValue::Literal(ir::SecondaryIndexLiteral::new(PropertyValue::from(value)).unwrap())
    /// };
    /// let set = exec::ExecEdgeSecondarySetPlan::exact_equalities(
    ///     index,
    ///     key,
    ///     ir::AtLeast::from_one_and_rest(literal("evt-1"), vec![literal("evt-2")]),
    /// );
    /// assert!(matches!(
    ///     set,
    ///     exec::ExecEdgeSecondarySetPlan::UniqueUnion { values, .. } if values.len() == 2
    /// ));
    /// ```
    pub fn exact_equalities(
        index: catalog::EdgeEqualityIndexMeta,
        key: catalog::ScopedPropertyKey,
        values: ir::AtLeast<ir::IndexValue, 1>,
    ) -> Self {
        let children = values
            .into_iter()
            .map(|value| Self::from(exact_edge_equality(index.clone(), key.clone(), value)))
            .filter(|child| !matches!(child, Self::Empty))
            .collect::<Vec<_>>();
        let points = children
            .iter()
            .filter_map(|child| match child {
                Self::Bitmap(exec::ExecEdgeBitmapExpr::PointRead { index, value, .. }) => {
                    Some((index.clone(), value.clone()))
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        let owners = children
            .iter()
            .filter_map(|child| match child {
                Self::Unique { lookup, .. } => Some((lookup.index.clone(), lookup.value.clone())),
                _ => None,
            })
            .collect::<Vec<_>>();
        let batched_points = points.len() >= 2;
        let batched_owners = owners.len() >= 2;
        let mut batch = batched_points.then(|| {
            Self::Bitmap(exec::ExecEdgeBitmapExpr::BatchedUnionRead {
                index: points[0].0.clone(),
                key: key.clone(),
                values: ir::AtLeast::try_from_vec(
                    points.into_iter().map(|(_, value)| value).collect(),
                )
                .expect("a batch holds at least two point reads"),
            })
        });
        let mut owner_batch = batched_owners.then(|| Self::UniqueUnion {
            index: owners[0].0.clone(),
            key: key.clone(),
            values: ir::AtLeast::try_from_vec(owners.into_iter().map(|(_, value)| value).collect())
                .expect("a batch holds at least two owner reads"),
        });
        let mut children = children
            .into_iter()
            .filter_map(|child| match child {
                Self::Bitmap(exec::ExecEdgeBitmapExpr::PointRead { .. }) if batched_points => {
                    batch.take()
                }
                Self::Unique { .. } if batched_owners => owner_batch.take(),
                child => Some(child),
            })
            .collect::<Vec<_>>();
        if children.is_empty() {
            return Self::Empty;
        }
        let driver = children.remove(0);
        let Some(rest) = ir::AtLeast::try_from_vec(children) else {
            return driver;
        };
        Self::Union {
            driver: Box::new(driver),
            rest,
        }
    }
}
