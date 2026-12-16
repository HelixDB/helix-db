use std::collections::BTreeSet;

use helix_ast::traversal::Order;
use serde::de::Error as DeError;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::{AtLeast, NonEmptyString};

/// Order key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderKey {
    /// Property.
    pub property: NonEmptyString,
    /// Direction.
    pub order: Order,
}

/// Virtual property that orders rows by their element ID.
pub const ELEMENT_ID_PROPERTY: &str = "$id";

impl OrderKey {
    /// The ascending element-ID key that breaks ties in every ID-ordered
    /// storage scan.
    ///
    /// ```
    /// use helix_ast::traversal::Order;
    /// use helix_planner::ir::{OrderKey, ELEMENT_ID_PROPERTY};
    ///
    /// let key = OrderKey::element_id_ascending();
    /// assert_eq!(key.property.as_ref(), ELEMENT_ID_PROPERTY);
    /// assert_eq!(key.order, Order::Asc);
    /// ```
    pub fn element_id_ascending() -> Self {
        Self {
            property: NonEmptyString::new(ELEMENT_ID_PROPERTY)
                .expect("element ID property is non-empty"),
            order: Order::Asc,
        }
    }
}

/// Invalid explicit sort key payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrderKeysError {
    /// More than one sort key references the same property.
    DuplicateProperty {
        /// Duplicate sort property.
        property: NonEmptyString,
    },
}

/// Non-empty explicit sort keys with unique properties.
///
/// ```
/// use helix_ast::traversal::Order;
/// use helix_planner::ir::{AtLeast, NonEmptyString, OrderKey, OrderKeys, OrderKeysError};
///
/// let age = NonEmptyString::new("age").unwrap();
/// let keys = OrderKeys::new(AtLeast::<_, 1>::from_one(OrderKey {
///     property: age.clone(),
///     order: Order::Asc,
/// })).unwrap();
/// assert_eq!(serde_json::to_string(&keys).unwrap(), r#"[{"property":"age","order":"asc"}]"#);
///
/// let duplicate = AtLeast::<_, 1>::from_one_and_rest(
///     OrderKey { property: NonEmptyString::new("age").unwrap(), order: Order::Asc },
///     vec![OrderKey { property: NonEmptyString::new("age").unwrap(), order: Order::Desc }],
/// );
/// assert!(matches!(
///     OrderKeys::new(duplicate),
///     Err(OrderKeysError::DuplicateProperty { .. })
/// ));
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderKeys {
    keys: AtLeast<OrderKey, 1>,
}

impl OrderKeys {
    /// Build explicit sort keys, returning an error for duplicate properties.
    pub fn new(keys: AtLeast<OrderKey, 1>) -> Result<Self, OrderKeysError> {
        let mut seen = BTreeSet::new();
        for key in &keys {
            if !seen.insert(key.property.clone()) {
                return Err(OrderKeysError::DuplicateProperty {
                    property: key.property.clone(),
                });
            }
        }
        Ok(Self { keys })
    }

    /// `[lead, $id asc]`, or `[lead]` alone when `lead` already orders by
    /// element ID.
    ///
    /// This is the complete order of a scan that visits values in `lead`
    /// order and equal values in ascending element-ID order, as range-index
    /// rows do in both scan directions.
    ///
    /// ```
    /// use helix_ast::traversal::Order;
    /// use helix_planner::ir::{NonEmptyString, OrderKey, OrderKeys};
    ///
    /// let age = OrderKey { property: NonEmptyString::new("age").unwrap(), order: Order::Desc };
    /// let keys = OrderKeys::with_ascending_id_ties(age.clone());
    /// assert_eq!(keys.as_ref(), &[age, OrderKey::element_id_ascending()]);
    ///
    /// let id = OrderKey { property: NonEmptyString::new("$id").unwrap(), order: Order::Desc };
    /// assert_eq!(OrderKeys::with_ascending_id_ties(id.clone()).as_ref(), &[id]);
    /// ```
    pub fn with_ascending_id_ties(lead: OrderKey) -> Self {
        if lead.property.as_ref() == ELEMENT_ID_PROPERTY {
            return Self::from(lead);
        }
        Self {
            keys: AtLeast::<_, 1>::from_one_and_rest(lead, vec![OrderKey::element_id_ascending()]),
        }
    }

    /// The leading key when this ordering is `[lead]` or `[lead, $id asc]`:
    /// exactly the requests that a scan ordered by `lead` with ascending
    /// element-ID ties satisfies (see [`OrderKeys::with_ascending_id_ties`]).
    ///
    /// ```
    /// use helix_ast::traversal::Order;
    /// use helix_planner::ir::{AtLeast, NonEmptyString, OrderKey, OrderKeys};
    ///
    /// let key = |property: &str, order| OrderKey {
    ///     property: NonEmptyString::new(property).unwrap(),
    ///     order,
    /// };
    /// let keys = |first, rest| OrderKeys::new(AtLeast::<_, 1>::from_one_and_rest(first, rest)).unwrap();
    ///
    /// let age = key("age", Order::Desc);
    /// assert_eq!(OrderKeys::from(age.clone()).lead_with_ascending_id_ties(), Some(&age));
    /// assert_eq!(
    ///     keys(age.clone(), vec![key("$id", Order::Asc)]).lead_with_ascending_id_ties(),
    ///     Some(&age),
    /// );
    /// // Descending ID ties and any other tie key need a sort.
    /// assert_eq!(keys(age.clone(), vec![key("$id", Order::Desc)]).lead_with_ascending_id_ties(), None);
    /// assert_eq!(keys(age.clone(), vec![key("name", Order::Asc)]).lead_with_ascending_id_ties(), None);
    /// assert_eq!(
    ///     keys(age, vec![key("$id", Order::Asc), key("name", Order::Asc)])
    ///         .lead_with_ascending_id_ties(),
    ///     None,
    /// );
    /// ```
    pub fn lead_with_ascending_id_ties(&self) -> Option<&OrderKey> {
        match self.as_ref() {
            [lead] => Some(lead),
            [lead, tie]
                if tie.property.as_ref() == ELEMENT_ID_PROPERTY && tie.order == Order::Asc =>
            {
                Some(lead)
            }
            _ => None,
        }
    }
}

impl AsRef<[OrderKey]> for OrderKeys {
    fn as_ref(&self) -> &[OrderKey] {
        self.keys.as_ref()
    }
}

impl From<OrderKey> for OrderKeys {
    fn from(key: OrderKey) -> Self {
        Self {
            keys: AtLeast::<_, 1>::from_one(key),
        }
    }
}

impl Serialize for OrderKeys {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        self.keys.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for OrderKeys {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let keys = AtLeast::<OrderKey, 1>::deserialize(deserializer)?;
        Self::new(keys).map_err(|err| match err {
            OrderKeysError::DuplicateProperty { property } => {
                D::Error::custom(format!("duplicate order key `{property}`"))
            }
        })
    }
}

/// Order execution plan.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderPlan {
    /// Executor must sort by one or more keys.
    ExplicitSort(OrderKeys),
    /// Access path already produces the order for one key.
    RangeIndex {
        /// Ordered key produced by the index.
        key: OrderKey,
        /// Index ID.
        index_id: NonEmptyString,
    },
}
