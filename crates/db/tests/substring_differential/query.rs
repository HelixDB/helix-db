//! Closed descriptions of the graph values, writes and reads the suite
//! generates, and their lowering to public requests and Cypher.
//!
//! Every read is a [`Query`]: a source, an optional filter, an optional grep
//! step, a window and a terminal. One description lowers to the native
//! request, its write-transaction form and, where Cypher can say it, a Cypher
//! statement, so every surface reads the same rows.

use std::collections::BTreeMap;

use helix_ast::batch::{self, ReadBatch, WriteBatch};
use helix_ast::expr::Predicate;
use helix_ast::graph::{EdgeRef, NodeRef};
use helix_ast::grep::GrepPattern;
use helix_ast::projection::PropertyProjection;
use helix_ast::query::{QueryRequest, QueryValue};
use helix_ast::traversal::{self, ReadOnly, Traversal, TraversalState};
use helix_ast::value::PropertyValue;
use serde_json::json;

pub const TENANT: &str = "tenant";
pub const APP: &str = "app";
pub const KEY: &str = "key";

/// Which element kind a scenario writes and reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Element {
    Node,
    Edge,
}

impl Element {
    /// The label the substring and equality indexes cover.
    pub const fn indexed_label(self) -> &'static str {
        match self {
            Self::Node => "Doc",
            Self::Edge => "LINK",
        }
    }

    /// A label no index covers.
    pub const fn other_label(self) -> &'static str {
        match self {
            Self::Node => "Other",
            Self::Edge => "ALT",
        }
    }

    pub const fn label(self, other: bool) -> &'static str {
        if other {
            self.other_label()
        } else {
            self.indexed_label()
        }
    }
}

/// A prefilter value: the tenant and app domains, including every value
/// equality treats specially.
#[derive(Debug, Clone, PartialEq)]
pub enum Scalar {
    Str(&'static str),
    /// `1`, which equality compares with `1.0`.
    Int1,
    Float1,
    Null,
    NaN,
    Object,
    /// One byte more than an equality index stores.
    Oversized,
}

impl Scalar {
    pub fn value(&self) -> PropertyValue {
        match self {
            Self::Str(text) => PropertyValue::String((*text).to_owned()),
            Self::Int1 => PropertyValue::I64(1),
            Self::Float1 => PropertyValue::F64(1.0),
            Self::Null => PropertyValue::Null,
            Self::NaN => PropertyValue::F64(f64::NAN),
            Self::Object => PropertyValue::Object(BTreeMap::from([(
                "k".to_owned(),
                PropertyValue::String("t0".to_owned()),
            )])),
            Self::Oversized => PropertyValue::String(oversized_equality_value()),
        }
    }

    pub fn query_value(&self) -> QueryValue {
        match self {
            Self::Str(text) => QueryValue::String((*text).to_owned()),
            Self::Int1 => QueryValue::I64(1),
            Self::Float1 => QueryValue::F64(1.0),
            Self::Null => QueryValue::Null,
            Self::NaN => QueryValue::F64(f64::NAN),
            Self::Object => QueryValue::Object(BTreeMap::from([(
                "k".to_owned(),
                QueryValue::String("t0".to_owned()),
            )])),
            Self::Oversized => QueryValue::String(oversized_equality_value()),
        }
    }

    /// The Cypher parameter, or `None` for NaN, which JSON cannot carry.
    fn json(&self) -> Option<serde_json::Value> {
        Some(match self {
            Self::Str(text) => json!(text),
            Self::Int1 => json!(1),
            Self::Float1 => json!(1.0),
            Self::Null => serde_json::Value::Null,
            Self::NaN => return None,
            Self::Object => json!({"k": "t0"}),
            Self::Oversized => json!(oversized_equality_value()),
        })
    }
}

fn oversized_equality_value() -> String {
    "z".repeat(helix_planner::ir::MAX_INDEXED_EQUALITY_BYTES + 1)
}

/// A text-property value: only `Str` is substring-indexed.
#[derive(Debug, Clone, PartialEq)]
pub enum Text {
    Str(String),
    DateTime(i64),
    Int(i64),
    Array(Vec<String>),
}

impl Text {
    pub fn value(&self) -> PropertyValue {
        match self {
            Self::Str(text) => PropertyValue::String(text.clone()),
            Self::DateTime(millis) => PropertyValue::DateTime(*millis),
            Self::Int(value) => PropertyValue::I64(*value),
            Self::Array(values) => PropertyValue::StringArray(values.clone()),
        }
    }
}

/// The text properties: `body` is the indexed one; `note` and `extra` are
/// other String properties (`extra` only appears through later writes).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TextProp {
    Body,
    Note,
    Extra,
}

impl TextProp {
    pub const fn name(self) -> &'static str {
        match self {
            Self::Body => "body",
            Self::Note => "note",
            Self::Extra => "extra",
        }
    }
}

/// One property assignment; `None` removes the property.
#[derive(Debug, Clone, PartialEq)]
pub enum Assign {
    Tenant(Option<Scalar>),
    App(Option<Scalar>),
    Text(TextProp, Option<Text>),
}

impl Assign {
    pub fn property(&self) -> &'static str {
        match self {
            Self::Tenant(_) => TENANT,
            Self::App(_) => APP,
            Self::Text(property, _) => property.name(),
        }
    }

    pub fn value(&self) -> Option<PropertyValue> {
        match self {
            Self::Tenant(value) | Self::App(value) => value.as_ref().map(Scalar::value),
            Self::Text(_, value) => value.as_ref().map(Text::value),
        }
    }
}

/// One graph write. Targets index the live entities in ID order, modulo
/// their count, when the write runs.
#[derive(Debug, Clone, PartialEq)]
pub enum Op {
    Add {
        other_label: bool,
        assigns: Vec<Assign>,
    },
    Set {
        target: usize,
        assign: Assign,
    },
    Relabel {
        target: usize,
        other_label: bool,
    },
    Delete {
        target: usize,
    },
}

/// A grep or `matches` pattern.
#[derive(Debug, Clone, PartialEq)]
pub struct Pattern {
    pub regex: bool,
    pub text: String,
    pub case_insensitive: bool,
    /// Bound as a query parameter instead of a literal.
    pub param: bool,
}

impl Pattern {
    pub fn regex(text: &str) -> Self {
        Self {
            regex: true,
            text: text.to_owned(),
            case_insensitive: false,
            param: false,
        }
    }

    pub fn literal(text: &str) -> Self {
        Self {
            regex: false,
            ..Self::regex(text)
        }
    }

    pub fn case_insensitive(self) -> Self {
        Self {
            case_insensitive: true,
            ..self
        }
    }

    pub fn param(self) -> Self {
        Self {
            param: true,
            ..self
        }
    }

    fn grep(&self, params: &mut Params) -> GrepPattern {
        let pattern = match (self.regex, self.param) {
            (true, false) => GrepPattern::regex(self.text.clone()),
            (false, false) => GrepPattern::literal(self.text.clone()),
            (true, true) => {
                GrepPattern::regex_param(params.bind(QueryValue::String(self.text.clone())))
            }
            (false, true) => {
                GrepPattern::literal_param(params.bind(QueryValue::String(self.text.clone())))
            }
        };
        if self.case_insensitive {
            pattern.case_insensitive()
        } else {
            pattern
        }
    }

    /// The Cypher `=~` operand that matches exactly the values this pattern
    /// finds a match in: `=~` matches the whole value.
    fn cypher(&self) -> String {
        let body = if self.regex {
            self.text.clone()
        } else {
            self.text.chars().fold(String::new(), |mut escaped, char| {
                if r"\.+*?()|[]{}^$#&-~".contains(char) {
                    escaped.push('\\');
                }
                escaped.push(char);
                escaped
            })
        };
        let flags = if self.case_insensitive { "i" } else { "" };
        format!("(?s:.*)(?{flags}:{body})(?s:.*)")
    }

    /// Whether `text` has a match, by the scan path's own matcher; `None`
    /// for an invalid pattern.
    pub fn is_match(&self, text: &str) -> Option<bool> {
        helix_grep::Matcher::compile(helix_grep::Pattern {
            kind: if self.regex {
                helix_grep::PatternKind::Regex
            } else {
                helix_grep::PatternKind::Literal
            },
            text: &self.text,
            case_insensitive: self.case_insensitive,
        })
        .ok()
        .map(|matcher| matcher.is_match(text))
    }
}

/// One filter conjunct.
#[derive(Debug, Clone, PartialEq)]
pub enum Atom {
    /// `tenant == value`, bound as a parameter when the flag is set.
    Tenant(Scalar, bool),
    App(Scalar),
    /// `contains`, bound as a parameter when the flag is set.
    Contains(TextProp, String, bool),
    StartsWith(TextProp, String),
    EndsWith(TextProp, String),
    Matches(TextProp, Pattern),
}

impl Atom {
    fn predicate(&self, params: &mut Params) -> Predicate {
        match self {
            // A parameter cannot carry NaN; it stays a literal.
            Self::Tenant(value, false) | Self::Tenant(value @ Scalar::NaN, true) => {
                Predicate::eq(TENANT, value.value())
            }
            Self::Tenant(value, true) => {
                Predicate::eq_param(TENANT, params.bind(value.query_value()))
            }
            Self::App(value) => Predicate::eq(APP, value.value()),
            Self::Contains(property, needle, false) => Predicate::contains(property.name(), needle),
            Self::Contains(property, needle, true) => Predicate::contains_param(
                property.name(),
                params.bind(QueryValue::String(needle.clone())),
            ),
            Self::StartsWith(property, prefix) => Predicate::starts_with(property.name(), prefix),
            Self::EndsWith(property, suffix) => Predicate::ends_with(property.name(), suffix),
            Self::Matches(property, pattern) => {
                Predicate::matches(property.name(), pattern.grep(params))
            }
        }
    }

    fn cypher(
        &self,
        variable: &str,
        params: &mut serde_json::Map<String, serde_json::Value>,
    ) -> Option<String> {
        let mut bind = |value: serde_json::Value| {
            let name = format!("p{}", params.len());
            params.insert(name.clone(), value);
            name
        };
        Some(match self {
            Self::Tenant(value, _) => format!("{variable}.{TENANT} = ${}", bind(value.json()?)),
            Self::App(value) => format!("{variable}.{APP} = ${}", bind(value.json()?)),
            Self::Contains(property, needle, _) => {
                format!(
                    "{variable}.{} CONTAINS ${}",
                    property.name(),
                    bind(json!(needle))
                )
            }
            Self::StartsWith(property, prefix) => {
                format!(
                    "{variable}.{} STARTS WITH ${}",
                    property.name(),
                    bind(json!(prefix))
                )
            }
            Self::EndsWith(property, suffix) => {
                format!(
                    "{variable}.{} ENDS WITH ${}",
                    property.name(),
                    bind(json!(suffix))
                )
            }
            Self::Matches(property, pattern) => {
                format!(
                    "{variable}.{} =~ ${}",
                    property.name(),
                    bind(json!(pattern.cypher()))
                )
            }
        })
    }
}

/// A boolean filter tree.
#[derive(Debug, Clone, PartialEq)]
pub enum Filter {
    Atom(Atom),
    Not(Box<Filter>),
    And(Vec<Filter>),
    Or(Vec<Filter>),
}

impl Filter {
    fn predicate(&self, params: &mut Params) -> Predicate {
        match self {
            Self::Atom(atom) => atom.predicate(params),
            Self::Not(inner) => Predicate::not(inner.predicate(params)),
            Self::And(operands) => Predicate::and(
                operands
                    .iter()
                    .map(|operand| operand.predicate(params))
                    .collect(),
            ),
            Self::Or(operands) => Predicate::or(
                operands
                    .iter()
                    .map(|operand| operand.predicate(params))
                    .collect(),
            ),
        }
    }

    fn cypher(
        &self,
        variable: &str,
        params: &mut serde_json::Map<String, serde_json::Value>,
    ) -> Option<String> {
        Some(match self {
            Self::Atom(atom) => atom.cypher(variable, params)?,
            Self::Not(inner) => format!("NOT ({})", inner.cypher(variable, params)?),
            Self::And(operands) | Self::Or(operands) => {
                let joiner = if matches!(self, Self::And(_)) {
                    " AND "
                } else {
                    " OR "
                };
                operands
                    .iter()
                    .map(|operand| {
                        operand
                            .cypher(variable, params)
                            .map(|text| format!("({text})"))
                    })
                    .collect::<Option<Vec<_>>>()?
                    .join(joiner)
            }
        })
    }

    /// Whether every pattern compiles and no prefilter value is one an
    /// equality index may refuse (Object, oversized).
    fn valid(&self) -> bool {
        match self {
            Self::Atom(Atom::Matches(_, pattern)) => pattern.is_match("").is_some(),
            Self::Atom(Atom::Tenant(value, _) | Atom::App(value)) => {
                !matches!(value, Scalar::Object | Scalar::Oversized)
            }
            Self::Atom(Atom::Contains(..) | Atom::StartsWith(..) | Atom::EndsWith(..)) => true,
            Self::Not(inner) => inner.valid(),
            Self::And(operands) | Self::Or(operands) => operands.iter().all(Self::valid),
        }
    }

    /// Drops parameter bindings, for plans built without parameters.
    pub fn inline(&self) -> Self {
        match self {
            Self::Atom(Atom::Tenant(value, _)) => Self::Atom(Atom::Tenant(value.clone(), false)),
            Self::Atom(Atom::Contains(property, needle, _)) => {
                Self::Atom(Atom::Contains(*property, needle.clone(), false))
            }
            Self::Atom(Atom::Matches(property, pattern)) => Self::Atom(Atom::Matches(
                *property,
                Pattern {
                    param: false,
                    ..pattern.clone()
                },
            )),
            Self::Atom(atom) => Self::Atom(atom.clone()),
            Self::Not(inner) => Self::Not(Box::new(inner.inline())),
            Self::And(operands) => Self::And(operands.iter().map(Self::inline).collect()),
            Self::Or(operands) => Self::Or(operands.iter().map(Self::inline).collect()),
        }
    }
}

/// Where a read starts.
#[derive(Debug, Clone, PartialEq)]
pub enum Source {
    /// Every element with one label.
    Label { other: bool },
    /// Live elements picked by position, in pick (not ID) order.
    Ids(Vec<usize>),
    /// A source predicate: the indexed label AND the filter.
    Where,
}

/// A grep step after the filter.
#[derive(Debug, Clone, PartialEq)]
pub struct Grep {
    pub other_label: bool,
    pub property: TextProp,
    pub pattern: Pattern,
    pub order_by_match_count: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Terminal {
    /// Element rows with their grep annotations.
    Rows,
    /// `$id`, the prefilters, the text properties and the annotations.
    Project,
    Count,
    Exists,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Window {
    Whole,
    Limit(usize),
    Range(usize, usize),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Query {
    pub source: Source,
    pub filter: Option<Filter>,
    pub grep: Option<Grep>,
    pub terminal: Terminal,
}

impl Query {
    /// Whether the read must succeed: every pattern compiles and no
    /// prefilter value is one an equality index may refuse.
    pub fn valid(&self) -> bool {
        self.filter.as_ref().is_none_or(Filter::valid)
            && self
                .grep
                .as_ref()
                .is_none_or(|grep| grep.pattern.is_match("").is_some())
    }

    pub fn inline(&self) -> Self {
        Self {
            filter: self.filter.as_ref().map(Filter::inline),
            grep: self.grep.as_ref().map(|grep| Grep {
                pattern: Pattern {
                    param: false,
                    ..grep.pattern.clone()
                },
                ..grep.clone()
            }),
            ..self.clone()
        }
    }

    /// Lowers the query, with `window` before the terminal, into `sink`.
    pub fn lower<K: Sink>(
        &self,
        element: Element,
        live: &[u64],
        window: Window,
        terminal: Terminal,
        sink: K,
    ) -> K::Out {
        let mut params = Params::default();
        let picked = |positions: &[usize]| -> Vec<u64> {
            if live.is_empty() {
                return Vec::new();
            }
            // An ID source refuses duplicates; keep each first pick.
            let mut seen = std::collections::BTreeSet::new();
            positions
                .iter()
                .map(|position| live[position % live.len()])
                .filter(|id| seen.insert(*id))
                .collect()
        };
        let label = element.indexed_label();
        let source_predicate = |params: &mut Params| {
            let label = Predicate::eq("$label", label);
            match &self.filter {
                Some(filter) => Predicate::and(vec![label, filter.predicate(params)]),
                None => label,
            }
        };
        // The filter of a `Where` source lives in the source predicate.
        let filter = match self.source {
            Source::Where => None,
            Source::Label { .. } | Source::Ids(_) => self.filter.as_ref(),
        };
        macro_rules! finish {
            ($traversal:expr) => {{
                let traversal = $traversal;
                let traversal = match filter {
                    Some(filter) => traversal.where_(filter.predicate(&mut params)),
                    None => traversal,
                };
                let traversal = match &self.grep {
                    Some(grep) => {
                        let traversal = traversal.grep(
                            element.label(grep.other_label),
                            grep.property.name(),
                            grep.pattern.grep(&mut params),
                        );
                        if grep.order_by_match_count {
                            traversal.order_by("$match_count", traversal::Order::Desc)
                        } else {
                            traversal
                        }
                    }
                    None => traversal,
                };
                let traversal = match window {
                    Window::Whole => traversal,
                    Window::Limit(limit) => traversal.limit(limit),
                    Window::Range(start, end) => traversal.range(start, end),
                };
                match terminal {
                    Terminal::Rows => sink.finish(traversal, params),
                    Terminal::Project => sink.finish(
                        traversal.project(
                            [
                                "$id",
                                TENANT,
                                APP,
                                "body",
                                "note",
                                "extra",
                                "$match_count",
                                "$matches",
                            ]
                            .into_iter()
                            .map(PropertyProjection::new)
                            .collect(),
                        ),
                        params,
                    ),
                    Terminal::Count => sink.finish(traversal.count(), params),
                    Terminal::Exists => sink.finish(traversal.exists(), params),
                }
            }};
        }
        match (element, &self.source) {
            (Element::Node, Source::Label { other }) => {
                finish!(traversal::g().n_with_label(element.label(*other)))
            }
            (Element::Node, Source::Ids(positions)) => {
                finish!(traversal::g().n(NodeRef::ids(picked(positions))))
            }
            (Element::Node, Source::Where) => {
                let predicate = source_predicate(&mut params);
                finish!(traversal::g().n_where(predicate))
            }
            (Element::Edge, Source::Label { other }) => {
                finish!(traversal::g().e_with_label(element.label(*other)))
            }
            (Element::Edge, Source::Ids(positions)) => {
                finish!(traversal::g().e(EdgeRef::ids(picked(positions))))
            }
            (Element::Edge, Source::Where) => {
                let predicate = source_predicate(&mut params);
                finish!(traversal::g().e_where(predicate))
            }
        }
    }

    /// The Cypher statement reading the same rows, ordered by ID, when
    /// Cypher can express the query.
    pub fn cypher(&self, element: Element) -> Option<(String, serde_json::Value)> {
        if self.grep.is_some() {
            return None;
        }
        let label = match self.source {
            Source::Label { other } => element.label(other),
            Source::Where => element.indexed_label(),
            Source::Ids(_) => return None,
        };
        let mut params = serde_json::Map::new();
        let filter = match &self.filter {
            Some(filter) => format!(" WHERE {}", filter.cypher("x", &mut params)?),
            None => String::new(),
        };
        let pattern = match element {
            Element::Node => format!("(x:{label})"),
            Element::Edge => format!("()-[x:{label}]->()"),
        };
        let returns = match self.terminal {
            Terminal::Rows => "RETURN id(x) AS id ORDER BY id".to_owned(),
            Terminal::Project => format!(
                "RETURN id(x) AS id, x.{TENANT} AS tenant, x.{APP} AS app, x.body AS body, \
                 x.note AS note, x.extra AS extra ORDER BY id"
            ),
            Terminal::Count => "RETURN count(*) AS count".to_owned(),
            Terminal::Exists => "RETURN count(*) > 0 AS exists".to_owned(),
        };
        Some((
            format!("MATCH {pattern}{filter} {returns}"),
            serde_json::Value::Object(params),
        ))
    }
}

/// Query parameters bound while a request is lowered.
#[derive(Debug, Default)]
pub struct Params(Vec<(String, QueryValue)>);

impl Params {
    fn bind(&mut self, value: QueryValue) -> String {
        let name = format!("p{}", self.0.len());
        self.0.push((name.clone(), value));
        name
    }

    pub fn apply(self, request: QueryRequest) -> QueryRequest {
        self.0.into_iter().fold(request, |request, (name, value)| {
            request.with_parameter_value(name, value)
        })
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// What a lowered traversal becomes.
pub trait Sink {
    type Out;
    fn finish<S: TraversalState>(
        self,
        traversal: Traversal<S, ReadOnly>,
        params: Params,
    ) -> Self::Out;
}

/// A read request returning `rows`.
pub struct ReadRequest;

impl Sink for ReadRequest {
    type Out = QueryRequest;

    fn finish<S: TraversalState>(
        self,
        traversal: Traversal<S, ReadOnly>,
        params: Params,
    ) -> QueryRequest {
        params.apply(QueryRequest::read(
            batch::read_batch()
                .var_as("rows", traversal)
                .returning(["rows"]),
        ))
    }
}

/// A parameterless read batch, for planning outside a request.
pub struct PlainReadBatch;

impl Sink for PlainReadBatch {
    type Out = ReadBatch;

    fn finish<S: TraversalState>(
        self,
        traversal: Traversal<S, ReadOnly>,
        params: Params,
    ) -> ReadBatch {
        assert!(params.is_empty(), "plans are built from inlined queries");
        batch::read_batch()
            .var_as("rows", traversal)
            .returning(["rows"])
    }
}

/// A write request whose writes run first and whose `rows` read sees them.
pub struct AfterWrites(pub WriteBatch);

impl Sink for AfterWrites {
    type Out = QueryRequest;

    fn finish<S: TraversalState>(
        self,
        traversal: Traversal<S, ReadOnly>,
        params: Params,
    ) -> QueryRequest {
        params.apply(QueryRequest::write(
            self.0.var_as("rows", traversal).returning(["rows"]),
        ))
    }
}
