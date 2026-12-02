use super::{Expression, QueryError, Result, Slot};
use crate::relational::{category, detail};
use std::collections::BTreeSet;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum BindingType {
    Node,
    Relationship,
    Path,
    Scalar,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Binding {
    pub name: String,
    pub kind: BindingType,
    pub nullable: bool,
    pub value_type: super::ValueType,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Direction {
    Outgoing,
    Incoming,
    Undirected,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct NodePattern {
    pub slot: Slot,
    pub label: Option<String>,
    pub properties: Vec<(String, Expression)>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RelationshipPattern {
    pub slot: Slot,
    pub from: Slot,
    pub to: Slot,
    pub direction: Direction,
    pub types: Vec<String>,
    pub properties: Vec<(String, Expression)>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct PathPattern {
    pub slot: Slot,
    pub nodes: Vec<Slot>,
    pub relationships: Vec<Slot>,
}

/// A conjunction of patterns; relationship uniqueness is scoped to this match.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Pattern {
    pub nodes: Vec<NodePattern>,
    pub relationships: Vec<RelationshipPattern>,
    pub paths: Vec<PathPattern>,
}

impl Pattern {
    /// A node-only pattern that can resume one correlated binding at a time.
    /// Repeated occurrences retain all their constraints and named paths.
    pub fn single_node(&self) -> Option<Slot> {
        let slot = self.nodes.first()?.slot;
        (self.relationships.is_empty() && self.nodes.iter().all(|node| node.slot == slot))
            .then_some(slot)
    }

    pub fn slots(&self) -> BTreeSet<Slot> {
        self.nodes
            .iter()
            .map(|n| n.slot)
            .chain(self.relationships.iter().map(|r| r.slot))
            .chain(self.paths.iter().map(|p| p.slot))
            .collect()
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Ordering {
    pub expression: Expression,
    pub descending: bool,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum PropertyMutation {
    Set {
        entity: Slot,
        key: String,
        value: Expression,
    },
    Remove {
        entity: Slot,
        key: String,
    },
    Replace {
        entity: Slot,
        properties: Expression,
    },
    Extend {
        entity: Slot,
        properties: Expression,
    },
}

/// Logical operators retain graph, scope, and effect boundaries explicitly.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum Operator {
    Match {
        pattern: Pattern,
        optional: bool,
        predicate: Option<super::SelectionProgram>,
    },
    Filter(super::SelectionProgram),
    Unwind {
        expression: Expression,
        slot: Slot,
    },
    Project {
        items: super::ProjectionProgram,
        distinct: bool,
        ordering: Vec<Ordering>,
        predicate: Option<super::SelectionProgram>,
        skip: Option<Expression>,
        limit: Option<Expression>,
    },
    Create(Pattern),
    Update(Vec<PropertyMutation>),
    Delete {
        entities: Vec<Expression>,
        detach: bool,
    },
}

impl Operator {
    /// All scalar roots owned by an operator, including inline pattern
    /// predicates and windows. Used for parameter and dependency validation.
    pub fn expressions(&self) -> Vec<&Expression> {
        match self {
            Self::Match {
                pattern, predicate, ..
            } => pattern
                .expressions()
                .into_iter()
                .chain(predicate.iter().map(|predicate| predicate.expression()))
                .collect(),
            Self::Create(pattern) => pattern.expressions(),
            Self::Filter(predicate) => vec![predicate.expression()],
            Self::Unwind { expression, .. } => vec![expression],
            Self::Project {
                items,
                ordering,
                predicate,
                skip,
                limit,
                ..
            } => items
                .iter()
                .map(|i| &i.expression)
                .chain(ordering.iter().map(|o| &o.expression))
                .chain(predicate.iter().map(|predicate| predicate.expression()))
                .chain(skip.iter())
                .chain(limit.iter())
                .collect(),
            Self::Update(updates) => updates
                .iter()
                .filter_map(|update| match update {
                    PropertyMutation::Set { value, .. } => Some(value),
                    PropertyMutation::Replace { properties, .. }
                    | PropertyMutation::Extend { properties, .. } => Some(properties),
                    PropertyMutation::Remove { .. } => None,
                })
                .collect(),
            Self::Delete { entities, .. } => entities.iter().collect(),
        }
    }
}

impl Pattern {
    fn expressions(&self) -> Vec<&Expression> {
        self.nodes
            .iter()
            .flat_map(|n| &n.properties)
            .chain(self.relationships.iter().flat_map(|r| &r.properties))
            .map(|(_, e)| e)
            .collect()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Effect {
    Read,
    Write,
}

/// Validated resolved query. Deserialization cannot bypass its constructor.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "QueryInput")]
pub struct Query {
    bindings: Vec<Binding>,
    operators: Vec<Operator>,
    returns: Vec<(String, Slot)>,
    effect: Effect,
    contracts: Vec<super::OperatorContract>,
    #[serde(skip)]
    layout: std::sync::Arc<super::RowLayout>,
}

#[derive(serde::Deserialize)]
struct QueryInput {
    bindings: Vec<Binding>,
    operators: Vec<Operator>,
    returns: Vec<(String, Slot)>,
}
impl TryFrom<QueryInput> for Query {
    type Error = QueryError;
    fn try_from(input: QueryInput) -> Result<Self> {
        // Effect and schemas are derived, never trusted from serialized input.
        Self::new(input.bindings, input.operators, input.returns)
    }
}

impl Query {
    pub fn parameters(&self) -> BTreeSet<String> {
        let mut parameters = BTreeSet::new();
        for expression in self.operators.iter().flat_map(Operator::expressions) {
            expression.visit(&mut |e| {
                let Expression::Parameter(name) = e else {
                    return;
                };
                parameters.insert(name.clone());
            });
        }
        parameters
    }
    pub fn new(
        bindings: Vec<Binding>,
        operators: Vec<Operator>,
        returns: Vec<(String, Slot)>,
    ) -> Result<Self> {
        if bindings.len() > 4096 || operators.len() > 4096 {
            return Err(QueryError::compile(
                category::RESOURCE_LIMIT,
                detail::PLAN_SIZE,
                "query exceeds the binding or operator budget",
            ));
        }
        let mut defined = BTreeSet::new();
        let mut effect = Effect::Read;
        let mut contracts = Vec::with_capacity(operators.len());
        let mut row_schema = super::RowSchema::empty(&bindings);
        let check = |expression: &Expression, defined: &BTreeSet<Slot>| -> Result<()> {
            expression.validate_shape()?;
            if expression.slots().iter().any(|s| !defined.contains(s)) {
                return Err(QueryError::compile(
                    category::INTERNAL_PLANNER_ERROR,
                    detail::UNBOUND_SLOT,
                    "expression references an undefined row slot",
                ));
            }
            Ok(())
        };
        for operator in &operators {
            let input = row_schema.clone();
            let outputs = match operator {
                Operator::Match { pattern, .. } | Operator::Create(pattern) => pattern.slots(),
                Operator::Unwind { slot, .. } => BTreeSet::from([*slot]),
                Operator::Project { items, .. } => items.iter().map(|i| i.slot).collect(),
                Operator::Filter(_) | Operator::Update(_) | Operator::Delete { .. } => {
                    BTreeSet::new()
                }
            };
            if outputs.iter().any(|s| s.0 as usize >= bindings.len()) {
                return Err(QueryError::compile(
                    category::INTERNAL_PLANNER_ERROR,
                    detail::INVALID_SCHEMA,
                    "operator output is outside the binding catalog",
                ));
            }
            match operator {
                Operator::Match { pattern, .. } | Operator::Create(pattern) => {
                    // This constructor owns the validation scope; an error
                    // discards it together with the unfinished query. Reuse it
                    // instead of cloning every unrelated visible binding.
                    defined.extend(outputs.iter().copied());
                    for node in &pattern.nodes {
                        if node.label.as_ref().is_some_and(String::is_empty) {
                            return Err(QueryError::compile(
                                category::INTERNAL_PLANNER_ERROR,
                                detail::EMPTY_LABEL,
                                "resolved node labels must be nonempty",
                            ));
                        }
                        if bindings.get(node.slot.0 as usize).is_none_or(|b| {
                            b.kind != BindingType::Node
                                && !matches!(
                                    b.value_type,
                                    super::ValueType::Any | super::ValueType::Null
                                )
                        }) {
                            return Err(QueryError::compile(
                                category::INTERNAL_PLANNER_ERROR,
                                detail::INVALID_NODE_SLOT,
                                "node pattern must bind a node",
                            ));
                        }
                        for (_, e) in &node.properties {
                            check(e, &defined)?;
                        }
                    }
                    for rel in &pattern.relationships {
                        if rel.types.iter().any(String::is_empty)
                            || [rel.from, rel.to]
                                .iter()
                                .any(|slot| !pattern.nodes.iter().any(|node| node.slot == *slot))
                        {
                            return Err(QueryError::compile(category::INTERNAL_PLANNER_ERROR, detail::INVALID_RELATIONSHIP_PATTERN, "relationship endpoints must be node pattern slots and types must be nonempty"));
                        }
                        if bindings.get(rel.slot.0 as usize).is_none_or(|b| {
                            b.kind != BindingType::Relationship
                                && !matches!(
                                    b.value_type,
                                    super::ValueType::Any | super::ValueType::Null
                                )
                        }) || !defined.contains(&rel.from)
                            || !defined.contains(&rel.to)
                        {
                            return Err(QueryError::compile(
                                category::INTERNAL_PLANNER_ERROR,
                                detail::INVALID_RELATIONSHIP_SLOT,
                                "relationship pattern has invalid endpoints or binding",
                            ));
                        }
                        for (_, e) in &rel.properties {
                            check(e, &defined)?;
                        }
                    }
                    for path in &pattern.paths {
                        if bindings[path.slot.0 as usize].kind != BindingType::Path
                            || pattern.nodes.iter().any(|node| node.slot == path.slot)
                            || pattern
                                .relationships
                                .iter()
                                .any(|rel| rel.slot == path.slot)
                            || path.nodes.iter().any(|s| {
                                !defined.contains(s)
                                    || !pattern.nodes.iter().any(|node| node.slot == *s)
                                    || (bindings[s.0 as usize].kind != BindingType::Node
                                        && !matches!(
                                            bindings[s.0 as usize].value_type,
                                            super::ValueType::Any | super::ValueType::Null
                                        ))
                            })
                            || path.relationships.iter().any(|s| {
                                !defined.contains(s)
                                    || (bindings[s.0 as usize].kind != BindingType::Relationship
                                        && !matches!(
                                            bindings[s.0 as usize].value_type,
                                            super::ValueType::Any | super::ValueType::Null
                                        ))
                            })
                        {
                            return Err(QueryError::compile(
                                category::INTERNAL_PLANNER_ERROR,
                                detail::INVALID_PATH,
                                "path members must belong to their pattern and have compatible types; the path output must be separate",
                            ));
                        }
                        if path.nodes.len() != path.relationships.len().saturating_add(1) {
                            return Err(QueryError::compile(
                                category::INTERNAL_PLANNER_ERROR,
                                detail::INVALID_PATH,
                                "path must alternate nodes and relationships",
                            ));
                        }
                        for (index, slot) in path.relationships.iter().enumerate() {
                            let connects = pattern.relationships.iter().any(|rel| {
                                rel.slot == *slot
                                    && ((rel.from == path.nodes[index]
                                        && rel.to == path.nodes[index + 1])
                                        || (rel.to == path.nodes[index]
                                            && rel.from == path.nodes[index + 1]))
                            });
                            if !connects {
                                return Err(QueryError::compile(
                                    category::INTERNAL_PLANNER_ERROR,
                                    detail::INVALID_PATH,
                                    "path relationship does not connect its adjacent nodes",
                                ));
                            }
                        }
                    }
                    if let Operator::Match {
                        predicate: Some(e), ..
                    } = operator
                    {
                        e.validate_input(&defined)?;
                    }
                    if matches!(operator, Operator::Create(_)) {
                        effect = Effect::Write;
                    }
                }
                Operator::Filter(e) => e.validate_input(&defined)?,
                Operator::Unwind { expression, slot } => {
                    check(expression, &defined)?;
                    defined.insert(*slot);
                }
                Operator::Project {
                    items,
                    ordering,
                    predicate,
                    skip,
                    limit,
                    ..
                } => {
                    items.validate_input(&defined)?;
                    let mut order_scope = defined.clone();
                    order_scope.extend(items.iter().map(|i| i.slot));
                    for order in ordering {
                        check(&order.expression, &order_scope)?;
                    }
                    if let Some(e) = predicate {
                        e.validate_input(&order_scope)?;
                    }
                    for e in skip.iter().chain(limit.iter()) {
                        check(e, &BTreeSet::new())?;
                    }
                    defined = items.iter().map(|i| i.slot).collect();
                }
                Operator::Update(items) => {
                    effect = Effect::Write;
                    for item in items {
                        let (entity, expression) = match item {
                            PropertyMutation::Set { entity, value, .. } => (entity, Some(value)),
                            PropertyMutation::Remove { entity, .. } => (entity, None),
                            PropertyMutation::Replace { entity, properties }
                            | PropertyMutation::Extend { entity, properties } => {
                                (entity, Some(properties))
                            }
                        };
                        check(&Expression::Slot(*entity), &defined)?;
                        if let Some(e) = expression {
                            check(e, &defined)?;
                        }
                    }
                }
                Operator::Delete { entities, .. } => {
                    effect = Effect::Write;
                    for e in entities {
                        check(e, &defined)?;
                    }
                }
            }
            let contract = super::OperatorContract::derive(operator, &input, &defined, &bindings);
            row_schema = contract.output().clone();
            contracts.push(contract);
        }
        if defined.iter().any(|s| s.0 as usize >= bindings.len())
            || returns.iter().any(|(_, s)| !defined.contains(s))
        {
            return Err(QueryError::compile(
                category::INTERNAL_PLANNER_ERROR,
                detail::INVALID_SCHEMA,
                "query output does not match the binding catalog",
            ));
        }
        let layout = std::sync::Arc::new(super::RowLayout::new(bindings.len(), &contracts));
        Ok(Self {
            bindings,
            operators,
            returns,
            effect,
            contracts,
            layout,
        })
    }
    pub fn contracts(&self) -> &[super::OperatorContract] {
        &self.contracts
    }
    /// Physical storage derived from the logical scopes. Binding IDs, types,
    /// nullability and serialized query contracts retain their logical meaning.
    ///
    /// ```
    /// use helix_planner::relational as r;
    /// let query = r::Query::new(vec![], vec![], vec![]).unwrap();
    /// assert_eq!(query.layout().width(), 0);
    /// assert_eq!(query.layout().cell(r::Slot(0)), None);
    /// ```
    pub fn layout(&self) -> &super::RowLayout {
        &self.layout
    }
    pub fn bindings(&self) -> &[Binding] {
        &self.bindings
    }
    /// Fails before anything runs where a comparison pairs a datetime with
    /// text once each parameter has the type of its bound value: a
    /// comparison, a text match, an IN member or a simple CASE's WHEN value
    /// against its subject. An operand takes its bound value's type when it is
    /// a parameter, a property path into a map parameter (`$obj.at`), or a
    /// variable a projection set to either (`WITH $at AS a`). The binder
    /// rejects the pairs whose types it knows without parameters; any other
    /// datetime and text compare as unknown at run time.
    ///
    /// It also fails, with the binder's `invalid_regex` error for a literal,
    /// where a `=~` pattern operand is bound to a string the regex engine
    /// rejects, so an invalid pattern fails the same way however many rows
    /// would reach it. Besides parameter-bound values, a pattern variable a
    /// projection set to a literal (`WITH '(' AS p`) is checked here, since
    /// the binder only checks a literal written in place. A pattern bound to
    /// a non-string keeps `=~`'s null result.
    ///
    /// ```
    /// use helix_planner::relational as r;
    /// let query = |expression: r::Expression| {
    ///     r::Query::new(
    ///         vec![r::Binding {
    ///             name: "x".into(), kind: r::BindingType::Scalar,
    ///             nullable: true, value_type: r::ValueType::Any,
    ///         }],
    ///         vec![r::Operator::Unwind {
    ///             expression: r::Expression::List(vec![expression]),
    ///             slot: r::Slot(0),
    ///         }],
    ///         vec![],
    ///     )
    ///     .unwrap()
    /// };
    /// let compare = |left: r::Expression, right: r::Expression| {
    ///     query(r::Expression::Binary(r::Binary::Equal, Box::new(left), Box::new(right)))
    /// };
    /// let at = || r::Expression::Parameter("at".into());
    /// let text = r::Expression::Literal(r::Value::String("2026-01-01".into()));
    /// let parameters = [("at".to_owned(), r::Value::DateTime(0))].into();
    /// let error = compare(at(), text.clone()).check_parameter_comparisons(&parameters).unwrap_err();
    /// assert_eq!(error.detail, r::detail::DATETIME_TEXT_COMPARISON);
    /// assert_eq!(error.phase, r::ErrorPhase::Compile);
    /// let clock = r::Expression::Function(r::Function::DateTime, vec![]);
    /// let text_parameter = [("at".to_owned(), r::Value::String("x".into()))].into();
    /// assert!(compare(clock.clone(), at()).check_parameter_comparisons(&text_parameter).is_err());
    /// // An IN member and a property of a map parameter count too.
    /// let member = query(r::Expression::Binary(
    ///     r::Binary::In,
    ///     Box::new(clock.clone()),
    ///     Box::new(r::Expression::List(vec![at()])),
    /// ));
    /// assert!(member.check_parameter_comparisons(&text_parameter).is_err());
    /// let object = [(
    ///     "at".to_owned(),
    ///     r::Value::Map([("text".to_owned(), r::Value::String("x".into()))].into()),
    /// )]
    /// .into();
    /// let property = r::Expression::Property(Box::new(at()), "text".into());
    /// assert!(compare(clock.clone(), property).check_parameter_comparisons(&object).is_err());
    /// // A parameter of another type, or a pair with no parameter, is left to run.
    /// assert!(compare(clock, at()).check_parameter_comparisons(&parameters).is_ok());
    /// let integer = [("at".to_owned(), r::Value::Integer(0))].into();
    /// assert!(compare(at(), text.clone()).check_parameter_comparisons(&integer).is_ok());
    /// // A `=~` pattern parameter must compile when it is a string.
    /// let regex = query(r::Expression::Binary(r::Binary::RegexMatch, Box::new(text), Box::new(at())));
    /// let invalid = [("at".to_owned(), r::Value::String("(".into()))].into();
    /// let error = regex.check_parameter_comparisons(&invalid).unwrap_err();
    /// assert_eq!(error.code(), "syntax_error:compile:invalid_regex");
    /// assert!(regex.check_parameter_comparisons(&text_parameter).is_ok());
    /// assert!(regex.check_parameter_comparisons(&integer).is_ok());
    /// ```
    pub fn check_parameter_comparisons(
        &self,
        parameters: &std::collections::BTreeMap<String, super::Value>,
    ) -> Result<()> {
        use super::{Binary as B, Value, ValueType as T};
        use std::collections::BTreeMap;
        /// Where a statically known operand value comes from. Only
        /// parameter values need the comparison checks, since the binder
        /// already typed literals; a `=~` pattern takes either.
        #[derive(Clone, Copy, PartialEq)]
        enum Origin {
            Parameter,
            Literal,
        }
        fn known<'a>(
            operand: &Expression,
            parameters: &'a BTreeMap<String, Value>,
            slots: &BTreeMap<Slot, (&'a Value, Origin)>,
        ) -> Option<(&'a Value, Origin)> {
            match operand {
                Expression::Parameter(name) => {
                    parameters.get(name).map(|value| (value, Origin::Parameter))
                }
                Expression::Slot(slot) => slots.get(slot).copied(),
                Expression::Property(value, key) => match known(value, parameters, slots)? {
                    (Value::Map(entries), origin) => entries.get(key).map(|value| (value, origin)),
                    _ => None,
                },
                _ => None,
            }
        }
        // Each slot a projection sets to a parameter-bound or literal value,
        // as of the last operator that sets it.
        let mut slots = BTreeMap::new();
        for operator in &self.operators {
            match operator {
                Operator::Project { items, .. } => {
                    let assigned = items
                        .iter()
                        .map(|item| {
                            let value = match &item.expression {
                                Expression::Literal(value) => Some((value, Origin::Literal)),
                                expression => known(expression, parameters, &slots),
                            };
                            (item.slot, value)
                        })
                        .collect::<Vec<_>>();
                    for (slot, value) in assigned {
                        match value {
                            Some(value) => slots.insert(slot, value),
                            None => slots.remove(&slot),
                        };
                    }
                }
                Operator::Unwind { slot, .. } => {
                    slots.remove(slot);
                }
                _ => {}
            }
        }
        let known = |operand: &Expression| known(operand, parameters, &slots);
        let bound = |operand: &Expression| {
            known(operand)
                .filter(|(_, origin)| *origin == Origin::Parameter)
                .map(|(value, _)| value)
        };
        let value_type = |operand: &Expression| {
            bound(operand)
                .map(T::of)
                .or_else(|| operand.value_type(&self.bindings).ok())
        };
        // Pairs with no parameter-bound operand were checked by the binder.
        let check = |a: Option<T>, b: Option<T>| match (a, b) {
            (Some(a), Some(b)) => super::types::comparable(a, b),
            _ => Ok(()),
        };
        self.operators
            .iter()
            .flat_map(Operator::expressions)
            .try_for_each(|expression| {
                expression.try_visit(&mut |expression| match expression {
                    Expression::Binary(B::In, a, list) => {
                        let a_bound = bound(a).is_some();
                        // Inferred only for a pair that needs it.
                        let a_type = std::cell::LazyCell::new(|| value_type(a));
                        let values = |members: &[Value]| {
                            members
                                .iter()
                                .try_for_each(|member| check(*a_type, Some(T::of(member))))
                        };
                        match (list.as_ref(), bound(list)) {
                            (_, Some(Value::List(members))) => values(members),
                            (Expression::Literal(Value::List(members)), _) if a_bound => {
                                values(members)
                            }
                            (Expression::List(members), _) => members
                                .iter()
                                .filter(|member| a_bound || bound(member).is_some())
                                .try_for_each(|member| check(*a_type, value_type(member))),
                            _ => Ok(()),
                        }
                    }
                    Expression::Binary(
                        B::Equal
                        | B::NotEqual
                        | B::Less
                        | B::LessEqual
                        | B::Greater
                        | B::GreaterEqual
                        | B::StartsWith
                        | B::EndsWith
                        | B::Contains,
                        a,
                        b,
                    ) if bound(a).is_some() || bound(b).is_some() => {
                        check(value_type(a), value_type(b))
                    }
                    // The binder already compiled a literal written in place,
                    // which `known` leaves out.
                    Expression::Binary(B::RegexMatch, _, pattern) => match known(pattern) {
                        Some((Value::String(text), _)) => {
                            helix_grep::Matcher::compile_full_match(helix_grep::Pattern {
                                kind: helix_grep::PatternKind::Regex,
                                text,
                                case_insensitive: false,
                            })
                            .map(drop)
                            .map_err(
                                |helix_grep::GrepError::InvalidPattern(message)| {
                                    QueryError::compile(
                                        category::SYNTAX_ERROR,
                                        detail::INVALID_REGEX,
                                        format!("invalid regular expression: {message}"),
                                    )
                                },
                            )
                        }
                        _ => Ok(()),
                    },
                    Expression::SimpleCase(case) => {
                        let operand_bound = bound(&case.operand).is_some();
                        let operand_type = std::cell::LazyCell::new(|| value_type(&case.operand));
                        case.branches
                            .iter()
                            .map(|(comparison, _)| comparison)
                            .filter(|comparison| operand_bound || bound(comparison).is_some())
                            .try_for_each(|comparison| check(*operand_type, value_type(comparison)))
                    }
                    _ => Ok(()),
                })
            })
    }
    pub fn operators(&self) -> &[Operator] {
        &self.operators
    }
    pub fn returns(&self) -> &[(String, Slot)] {
        &self.returns
    }
    pub fn effect(&self) -> Effect {
        self.effect
    }
}
