//! Scenarios: an initial load, then interleaved writes and reads, run on a
//! [`Pair`] and checked against each other and against the [`Model`].

use std::collections::{BTreeMap, BTreeSet};

use helix_ast::batch::{self, WriteBatch};
use helix_ast::expr::Predicate;
use helix_ast::graph::{EdgeRef, NodeRef};
use helix_ast::projection::PropertyProjection;
use helix_ast::query::QueryRequest;
use helix_ast::traversal;
use helix_ast::value::{PropertyInput, PropertyValue};
use proptest::prelude::*;
use proptest::sample::select;
use serde_json::Value;

use super::harness::{Cost, Coverage, Mode, Pair, Prefilters};
use super::model::{Entity, Model};
use super::query::{
    AfterWrites, Assign, Atom, Element, Filter, Grep, Op, Pattern, PlainReadBatch, Query,
    ReadRequest, Scalar, Source, Terminal, Text, TextProp, Window, KEY,
};

/// One scenario step.
#[derive(Debug, Clone)]
pub enum Step {
    /// One write transaction.
    Write(Vec<Op>),
    /// A read, whole and under every window, count and existence check.
    Read(Query),
    /// One write and a read that sees it, in one transaction.
    WriteThenRead(Op, Query),
    /// The query's Cypher form, when it has one.
    Cypher(Query),
    /// Plan the query, run the writes (and drop and rebuild the index in
    /// modes that build it), then execute the old plan.
    StalePlan(Query, Vec<Op>),
    /// Drop and rebuild the subject's index, in modes that build it.
    DropRebuild,
    /// Drop the subject's index and rebuild it one lifecycle step at a
    /// time, with one write and the read after each step (in modes that
    /// build it; elsewhere only the writes and reads).
    RebuildUnderWrites(Vec<Op>, Query),
    /// Compare text atoms on every label with the model.
    Audit,
}

#[derive(Debug, Clone)]
pub struct Scenario {
    pub prefilters: Prefilters,
    /// Adds loaded before the subject enters its mode.
    pub initial: Vec<Op>,
    pub steps: Vec<Step>,
}

/// Endpoints edges hang between; created before the initial load.
const ANCHORS: usize = 3;

/// Runs `scenario` on a fresh pair and returns how many subject filters read
/// an index.
pub async fn run_scenario(
    mode: Mode,
    coverage: Coverage,
    element: Element,
    scenario: &Scenario,
) -> u64 {
    let pair = Pair::open(
        mode,
        coverage,
        element,
        scenario.prefilters,
        Cost::PreferIndex,
    )
    .await;
    let mut runner = Runner {
        pair,
        model: Model::default(),
        anchors: Vec::new(),
    };
    if element == Element::Edge {
        runner.anchors = runner.add_anchors().await;
    }
    // One transaction per element, so a refused value skips only its own.
    for op in &scenario.initial {
        runner.write(std::slice::from_ref(op), "initial load").await;
    }
    runner.pair.enter_mode().await;
    for (ordinal, step) in scenario.steps.iter().enumerate() {
        runner.step(step, &format!("step {ordinal} {step:?}")).await;
    }
    runner.audit("final audit").await;
    let index_reads = runner.pair.index_reads();
    runner.pair.close().await;
    index_reads
}

struct Runner {
    pair: Pair,
    model: Model,
    anchors: Vec<u64>,
}

impl Runner {
    async fn step(&mut self, step: &Step, context: &str) {
        match step {
            Step::Write(ops) => self.write(ops, context).await,
            Step::Read(query) => self.read(query, context).await,
            Step::WriteThenRead(op, query) => self.write_then_read(op, query, context).await,
            Step::Cypher(query) => {
                let Some((statement, parameters)) = query.cypher(self.pair.element) else {
                    return;
                };
                let answer = self.pair.compare_cypher(&statement, parameters).await;
                assert!(
                    answer.is_ok() || !query.valid(),
                    "{context}: {statement}: {answer:?}"
                );
            }
            Step::StalePlan(query, ops) => {
                let read = query.inline().lower(
                    self.pair.element,
                    &self.model.live(),
                    Window::Whole,
                    query.terminal,
                    PlainReadBatch,
                );
                let plans = self.pair.plan(&read);
                self.write(ops, context).await;
                self.pair.drop_and_rebuild().await;
                self.pair.execute(plans, context).await;
            }
            Step::DropRebuild => self.pair.drop_and_rebuild().await,
            Step::RebuildUnderWrites(ops, query) => {
                // Other modes never advance their indexes.
                let operations = self.pair.start_rebuild().await;
                for op in ops {
                    if operations.is_some() {
                        self.pair.advance().await;
                    }
                    self.write(std::slice::from_ref(op), context).await;
                    self.read(query, context).await;
                }
                let Some(operations) = operations else {
                    return;
                };
                self.pair.finish_rebuild(operations).await;
                self.read(query, context).await;
            }
            Step::Audit => self.audit(context).await,
        }
    }

    async fn add_anchors(&mut self) -> Vec<u64> {
        let request = (0..ANCHORS).fold(batch::write_batch(), |request, ordinal| {
            request.var_as(
                &format!("anchor{ordinal}"),
                traversal::g()
                    .add_n("Anchor", Vec::<(&str, PropertyInput)>::new())
                    .id(),
            )
        });
        let names = (0..ANCHORS).map(|ordinal| format!("anchor{ordinal}"));
        let response = self
            .pair
            .write(
                QueryRequest::write(request.returning(names.clone())),
                "anchors",
            )
            .await
            .expect("anchors are created");
        names.map(|name| first_id(&response[&name])).collect()
    }

    /// Adds `ops` to `request`, applying them to `model` (a copy kept only
    /// if the write commits), and returns the elements it adds by key. Each live element is written at most
    /// once per transaction.
    fn stage(
        &self,
        model: &mut Model,
        ops: &[Op],
        mut request: WriteBatch,
    ) -> (WriteBatch, Vec<(i64, Entity)>, usize) {
        let live = model.live();
        let mut touched = BTreeSet::new();
        let mut added = Vec::new();
        let mut staged = 0;
        for (ordinal, op) in ops.iter().enumerate() {
            let name = format!("w{ordinal}");
            let target = |position: &usize| (!live.is_empty()).then(|| live[position % live.len()]);
            match op {
                Op::Add {
                    other_label,
                    assigns,
                } => {
                    let key = model.next_key();
                    let properties = assigns
                        .iter()
                        .filter_map(|assign| assign.value().map(|value| (assign.property(), value)))
                        .chain([(KEY, PropertyValue::I64(key))])
                        .collect::<BTreeMap<_, _>>();
                    let label = self.pair.element.label(*other_label);
                    let inputs = properties
                        .iter()
                        .map(|(name, value)| (*name, PropertyInput::Value(value.clone())))
                        .collect::<Vec<_>>();
                    staged += 1;
                    request = match self.pair.element {
                        Element::Node => request.var_as(&name, traversal::g().add_n(label, inputs)),
                        Element::Edge => {
                            let from = self.anchors[usize::try_from(key).unwrap() % ANCHORS];
                            let to = self.anchors[usize::try_from(key / 2).unwrap() % ANCHORS];
                            request.var_as(
                                &name,
                                traversal::g().n(NodeRef::id(from)).add_e(
                                    label,
                                    NodeRef::id(to),
                                    inputs,
                                ),
                            )
                        }
                    };
                    added.push((key, Entity { label, properties }));
                }
                Op::Set {
                    target: position,
                    assign,
                } => {
                    let Some(id) = target(position).filter(|id| touched.insert(*id)) else {
                        continue;
                    };
                    let entity = model.get_mut(id);
                    let property = assign.property();
                    staged += 1;
                    request = match (assign.value(), self.pair.element) {
                        (Some(value), Element::Node) => {
                            entity.properties.insert(property, value.clone());
                            request.var_as(
                                &name,
                                traversal::g()
                                    .n(NodeRef::id(id))
                                    .set_property(property, value),
                            )
                        }
                        (Some(value), Element::Edge) => {
                            entity.properties.insert(property, value.clone());
                            request.var_as(
                                &name,
                                traversal::g()
                                    .e(EdgeRef::id(id))
                                    .set_property(property, value),
                            )
                        }
                        (None, Element::Node) => {
                            entity.properties.remove(property);
                            request.var_as(
                                &name,
                                traversal::g().n(NodeRef::id(id)).remove_property(property),
                            )
                        }
                        (None, Element::Edge) => {
                            entity.properties.remove(property);
                            request.var_as(
                                &name,
                                traversal::g().e(EdgeRef::id(id)).remove_property(property),
                            )
                        }
                    };
                }
                Op::Relabel {
                    target: position,
                    other_label,
                } => {
                    // Edges have no relabel.
                    if self.pair.element == Element::Edge {
                        continue;
                    }
                    let Some(id) = target(position).filter(|id| touched.insert(*id)) else {
                        continue;
                    };
                    let label = self.pair.element.label(*other_label);
                    model.get_mut(id).label = label;
                    staged += 1;
                    request = request.var_as(
                        &name,
                        traversal::g()
                            .n(NodeRef::id(id))
                            .set_property("$label", label),
                    );
                }
                Op::Delete { target: position } => {
                    let Some(id) = target(position).filter(|id| touched.insert(*id)) else {
                        continue;
                    };
                    model.remove(id);
                    staged += 1;
                    request = match self.pair.element {
                        Element::Node => {
                            request.var_as(&name, traversal::g().n(NodeRef::id(id)).drop())
                        }
                        Element::Edge => {
                            request.var_as(&name, traversal::g().e(EdgeRef::id(id)).drop())
                        }
                    };
                }
            }
        }
        (request, added, staged)
    }

    /// Reads the IDs of freshly added elements by their keys.
    async fn register(&mut self, added: Vec<(i64, Entity)>, context: &str) {
        if added.is_empty() {
            return;
        }
        let keys = PropertyValue::I64Array(added.iter().map(|(key, _)| *key).collect());
        let predicate = Predicate::is_in(KEY, keys);
        let projection = || vec![PropertyProjection::new("$id"), PropertyProjection::new(KEY)];
        let read = match self.pair.element {
            Element::Node => batch::read_batch().var_as(
                "rows",
                traversal::g().n_where(predicate).project(projection()),
            ),
            Element::Edge => batch::read_batch().var_as(
                "rows",
                traversal::g().e_where(predicate).project(projection()),
            ),
        };
        let rows = self
            .pair
            .rows(QueryRequest::read(read.returning(["rows"])), context)
            .await
            .expect("added elements are readable");
        let ids = rows_of(&rows)
            .iter()
            .map(|row| {
                (
                    row[KEY].as_i64().expect("key"),
                    row["$id"].as_u64().expect("$id"),
                )
            })
            .collect::<BTreeMap<_, _>>();
        assert_eq!(
            ids.len(),
            added.len(),
            "{context}: every add is visible: {rows}"
        );
        for (key, entity) in added {
            self.model.insert(ids[&key], entity);
        }
    }

    async fn write(&mut self, ops: &[Op], context: &str) {
        if ops.is_empty() {
            return;
        }
        let mut model = self.model.clone();
        let (request, added, staged) = self.stage(&mut model, ops, batch::write_batch());
        if staged == 0 {
            return;
        }
        // A write both refuse (an equality index rejects Object values)
        // changes neither.
        let request = QueryRequest::write(request.returning(Vec::<String>::new()));
        if self.pair.write(request, context).await.is_ok() {
            self.model = model;
            self.register(added, context).await;
        }
    }

    async fn write_then_read(&mut self, op: &Op, query: &Query, context: &str) {
        // The read targets the elements live before the write.
        let live = self.model.live();
        let mut model = self.model.clone();
        let (request, added, _) =
            self.stage(&mut model, std::slice::from_ref(op), batch::write_batch());
        let request = query.lower(
            self.pair.element,
            &live,
            Window::Whole,
            query.terminal,
            AfterWrites(request),
        );
        // A read error (an invalid pattern) rolls the write back on both.
        if self.pair.write(request, context).await.is_ok() {
            self.model = model;
            self.register(added, context).await;
        }
    }

    /// One read whole (dispatch) and under windows, counts and existence
    /// checks (pull); each must also agree with the whole read.
    async fn read(&self, query: &Query, context: &str) {
        let live = self.model.live();
        let run = |window: Window, terminal: Terminal| {
            let request = query.lower(self.pair.element, &live, window, terminal, ReadRequest);
            let context = format!("{context} {window:?} {terminal:?}");
            async move { (self.pair.rows(request, &context).await, context) }
        };
        let (whole, _) = run(Window::Whole, query.terminal).await;
        let Ok(whole) = whole else {
            assert!(
                !query.valid(),
                "{context}: a valid read succeeds: {whole:?}"
            );
            return;
        };
        if matches!(query.terminal, Terminal::Count | Terminal::Exists) {
            return;
        }
        // An invalid pattern fails only the reads that compile it: a grep
        // over no rows never does, while its count does. Both databases
        // still answer every terminal alike.
        let valid = query.valid();
        let rows = rows_of(&whole);
        for window in [
            Window::Limit(1),
            Window::Limit(2),
            Window::Limit(rows.len().max(1)),
            Window::Limit(rows.len() + 1),
            Window::Range(1, 3),
        ] {
            let (windowed, context) = run(window, query.terminal).await;
            if !valid {
                continue;
            }
            let (start, end) = match window {
                Window::Limit(limit) => (0, limit),
                Window::Range(start, end) => (start, end),
                Window::Whole => unreachable!("windows are bounded"),
            };
            let expected = &rows[start.min(rows.len())..end.min(rows.len())];
            assert_eq!(
                rows_of(&windowed.unwrap_or_else(|code| panic!("{context}: {code:?}"))),
                expected,
                "{context}: a window is a slice of the whole read"
            );
        }
        let (count, context) = run(Window::Whole, Terminal::Count).await;
        assert!(
            !valid || count == Ok(Value::from(rows.len())),
            "{context}: {count:?}"
        );
        let (exists, context) = run(Window::Whole, Terminal::Exists).await;
        assert!(
            !valid || exists == Ok(Value::Bool(!rows.is_empty())),
            "{context}: {exists:?}"
        );
    }

    /// Text atoms on every label, on both databases and the model.
    async fn audit(&self, context: &str) {
        for other in [false, true] {
            let label = self.pair.element.label(other);
            for atom in audit_atoms() {
                let query = Query {
                    source: Source::Label { other },
                    filter: Some(Filter::Atom(atom.clone())),
                    grep: None,
                    terminal: Terminal::Rows,
                };
                let request = query.lower(
                    self.pair.element,
                    &[],
                    Window::Whole,
                    Terminal::Rows,
                    ReadRequest,
                );
                let context = format!("{context} audit {label} {atom:?}");
                let rows = self
                    .pair
                    .rows(request, &context)
                    .await
                    .unwrap_or_else(|code| panic!("{context}: {code:?}"));
                let mut ids = rows_of(&rows)
                    .iter()
                    .map(|row| row["$id"].as_u64().expect("$id"))
                    .collect::<Vec<_>>();
                ids.sort_unstable();
                assert_eq!(
                    ids,
                    self.model.matching(label, &atom),
                    "{context}: rows match the model"
                );
            }
        }
    }
}

fn audit_atoms() -> Vec<Atom> {
    vec![
        Atom::Matches(TextProp::Body, Pattern::regex(r"NCT\d+")),
        Atom::Matches(TextProp::Body, Pattern::regex(r"(?i)kelvin")),
        Atom::Matches(TextProp::Body, Pattern::literal("ab").case_insensitive()),
        Atom::Matches(
            TextProp::Body,
            Pattern::literal("straße").case_insensitive(),
        ),
        Atom::Matches(TextProp::Body, Pattern::regex("µ|μ")),
        Atom::Matches(TextProp::Note, Pattern::regex(r"\p{Nd}{3}")),
        Atom::Contains(TextProp::Body, "BRCA".to_owned(), false),
        Atom::Contains(TextProp::Body, "ab".to_owned(), false),
        Atom::Contains(TextProp::Body, String::new(), false),
        Atom::Contains(TextProp::Extra, "é".to_owned(), false),
        Atom::StartsWith(TextProp::Body, "NCT".to_owned()),
        Atom::EndsWith(TextProp::Body, "e".to_owned()),
        // The properties only an all-strings index holds for `body`'s label.
        Atom::Contains(TextProp::Extra, "NCT".to_owned(), false),
        Atom::Contains(TextProp::Note, "abc".to_owned(), false),
        Atom::Matches(
            TextProp::Extra,
            Pattern::regex(r"(?i)kelvin|strasse|timeout|olaparib"),
        ),
        Atom::Matches(TextProp::Note, Pattern::literal("BRCA1").case_insensitive()),
    ]
}

/// The rows of a stream answer: an array, one optional scalar, or nothing.
pub fn rows_of(answer: &Value) -> Vec<Value> {
    match answer {
        Value::Array(rows) => rows.clone(),
        Value::Null => Vec::new(),
        row @ (Value::Bool(_) | Value::Number(_) | Value::String(_) | Value::Object(_)) => {
            vec![row.clone()]
        }
    }
}

fn first_id(answer: &Value) -> u64 {
    rows_of(answer)
        .first()
        .and_then(Value::as_u64)
        .unwrap_or_else(|| panic!("an ID: {answer}"))
}

// ---------------------------------------------------------------------------
// Generation.
// ---------------------------------------------------------------------------

/// Tokens that collide on grams, case-fold orbits (`K`/`k`/Kelvin, `s`/`ſ`,
/// `µ`/`μ`, `ß`), multi-script digits, white space and multi-byte scalars.
pub const TOKENS: &[&str] = &[
    "NCT01234567",
    "nct00000001",
    "c.68_69delAG",
    "cX68_69delAG",
    "BRCA1",
    "olaparib",
    "Straße",
    "STRASSE",
    "\u{212A}elvin",
    "kelvin",
    "ſtop",
    "µs",
    "μs",
    "Café",
    "😀",
    "٣٤٥",
    "\u{3000}",
    "\n",
    "ab",
    "abc",
    "a",
    "é",
    "\"user_id\": 42",
    "ERR-2048",
    "timeout",
    "refused",
];

/// Regexes: anchors, classes, repetition, alternation, `(?i)`, `(?s)`,
/// word boundaries, an empty repetition, and two invalid patterns.
pub const REGEXES: &[&str] = &[
    r"NCT\d{8}",
    r"nct\d+",
    r"c\.\d+_\d+del[ACGT]+",
    r"BRCA\d",
    r"(?i)strasse",
    r"stra(ß|ss)e",
    r"\bab\b",
    r"a.c",
    r"^NCT",
    r"\d{3}$",
    r"[kK]elvin",
    r"(?i)kelvin",
    r"µ|μ",
    r"\p{Nd}{3}",
    r"\s{2}",
    r"timeout|refused|reset by peer",
    r#""user_id":\s*\d+"#,
    r"ERR-\d{4,}",
    "😀",
    "é",
    r"(?s)ab.c",
    r"x{0}abc",
    r"(?i)ſtop",
    "(",
    "a*",
];

fn scalar(values: [&'static str; 2]) -> impl Strategy<Value = Scalar> {
    prop_oneof![
        24 => select(values.to_vec()).prop_map(Scalar::Str),
        2 => Just(Scalar::Int1),
        2 => Just(Scalar::Float1),
        2 => Just(Scalar::Null),
        2 => Just(Scalar::NaN),
        2 => Just(Scalar::Object),
        1 => Just(Scalar::Oversized),
    ]
}

fn tenant() -> impl Strategy<Value = Scalar> {
    scalar(["t0", "t1"])
}

fn app() -> impl Strategy<Value = Scalar> {
    scalar(["a0", "a1"])
}

fn text_string() -> BoxedStrategy<String> {
    prop_oneof![
        3 => prop::collection::vec((select(TOKENS), select(vec!["", " ", "\t"])), 0..6).prop_map(
            |parts| parts.into_iter().map(|(token, separator)| format!("{token}{separator}")).collect()
        ),
        1 => "[a-cA-CKkſé😀0-9 \n]{0,10}",
    ]
    .boxed()
}

fn text() -> impl Strategy<Value = Text> {
    prop_oneof![
        8 => text_string().prop_map(Text::Str),
        1 => (0_i64..2_000_000_000_000).prop_map(Text::DateTime),
        1 => (-5_i64..5).prop_map(Text::Int),
        1 => prop::collection::vec(text_string(), 0..3).prop_map(Text::Array),
    ]
}

/// Mostly `body`, the property every coverage indexes, and the others often
/// enough that writes and filters over them reach an all-strings index.
fn text_prop() -> impl Strategy<Value = TextProp> {
    prop_oneof![2 => Just(TextProp::Body), 1 => Just(TextProp::Note), 1 => Just(TextProp::Extra)]
}

/// Needles: whole tokens, token slices (often under three scalars, which no
/// gram can cover) and short or empty strings.
fn needle() -> impl Strategy<Value = String> {
    prop_oneof![
        select(TOKENS).prop_map(str::to_owned),
        (select(TOKENS), 0_usize..8, 1_usize..5).prop_map(|(token, skip, take)| token
            .chars()
            .skip(skip)
            .take(take)
            .collect()),
        "[a-cA-CKé0-9 ]{0,2}",
    ]
}

fn pattern() -> impl Strategy<Value = Pattern> {
    (
        prop_oneof![
            select(REGEXES).prop_map(Pattern::regex),
            needle().prop_map(|needle| Pattern::literal(&needle)),
        ],
        any::<bool>(),
        any::<bool>(),
    )
        .prop_map(|(pattern, case_insensitive, param)| Pattern {
            case_insensitive,
            param,
            ..pattern
        })
}

fn text_atom() -> impl Strategy<Value = Atom> {
    prop_oneof![
        3 => (text_prop(), pattern()).prop_map(|(property, pattern)| Atom::Matches(property, pattern)),
        2 => (text_prop(), needle(), any::<bool>())
            .prop_map(|(property, needle, param)| Atom::Contains(property, needle, param)),
        1 => (text_prop(), needle()).prop_map(|(property, prefix)| Atom::StartsWith(property, prefix)),
        1 => (text_prop(), needle()).prop_map(|(property, suffix)| Atom::EndsWith(property, suffix)),
    ]
}

fn atom() -> impl Strategy<Value = Atom> {
    prop_oneof![
        3 => text_atom(),
        1 => (tenant(), any::<bool>()).prop_map(|(tenant, param)| Atom::Tenant(tenant, param)),
        1 => app().prop_map(Atom::App),
    ]
}

/// Filters: the customer shape (tenant AND app AND text atoms) most often,
/// then single atoms and AND/OR/NOT trees.
fn filter() -> impl Strategy<Value = Filter> {
    let tree = atom()
        .prop_map(Filter::Atom)
        .prop_recursive(2, 8, 3, |inner| {
            prop_oneof![
                inner
                    .clone()
                    .prop_map(|filter| Filter::Not(Box::new(filter))),
                prop::collection::vec(inner.clone(), 2..=3).prop_map(Filter::And),
                prop::collection::vec(inner, 2..=3).prop_map(Filter::Or),
            ]
        });
    let text_tree = prop_oneof![
        3 => text_atom().prop_map(Filter::Atom),
        1 => prop::collection::vec(text_atom().prop_map(Filter::Atom), 2..=3).prop_map(Filter::Or),
        1 => prop::collection::vec(text_atom().prop_map(Filter::Atom), 2..=3).prop_map(Filter::And),
    ];
    let customer = (
        prop::option::of((tenant(), any::<bool>())),
        prop::option::of(app()),
        text_tree,
    )
        .prop_map(|(tenant, app, text)| {
            let mut operands = tenant
                .map(|(tenant, param)| Filter::Atom(Atom::Tenant(tenant, param)))
                .into_iter()
                .chain(app.map(|app| Filter::Atom(Atom::App(app))))
                .chain([text])
                .collect::<Vec<_>>();
            if operands.len() == 1 {
                operands.remove(0)
            } else {
                Filter::And(operands)
            }
        });
    prop_oneof![3 => customer, 1 => atom().prop_map(Filter::Atom), 1 => tree]
}

fn query() -> impl Strategy<Value = Query> {
    let source = prop_oneof![
        4 => Just(Source::Label { other: false }),
        1 => Just(Source::Label { other: true }),
        1 => prop::collection::vec(any::<usize>(), 0..6).prop_map(Source::Ids),
        2 => Just(Source::Where),
    ];
    let grep = (any::<bool>(), text_prop(), pattern(), any::<bool>()).prop_map(
        |(other_label, property, pattern, order_by_match_count)| Grep {
            other_label: other_label && property == TextProp::Note,
            property,
            pattern,
            order_by_match_count,
        },
    );
    let terminal = prop_oneof![
        4 => Just(Terminal::Rows),
        2 => Just(Terminal::Project),
        1 => Just(Terminal::Count),
        1 => Just(Terminal::Exists),
    ];
    (
        source,
        prop::option::weighted(0.85, filter()),
        prop::option::weighted(0.3, grep),
        terminal,
    )
        .prop_map(|(source, filter, grep, terminal)| Query {
            source,
            filter,
            grep,
            terminal,
        })
}

fn assign() -> impl Strategy<Value = Assign> {
    prop_oneof![
        2 => prop::option::weighted(0.85, tenant()).prop_map(Assign::Tenant),
        2 => prop::option::weighted(0.85, app()).prop_map(Assign::App),
        5 => (text_prop(), prop::option::weighted(0.85, text()))
            .prop_map(|(property, text)| Assign::Text(property, text)),
    ]
}

fn add() -> impl Strategy<Value = Op> {
    (
        prop::bool::weighted(0.2),
        prop::option::weighted(0.9, tenant()),
        prop::option::weighted(0.9, app()),
        prop::option::weighted(0.9, text()),
        prop::option::weighted(0.4, text()),
    )
        .prop_map(|(other_label, tenant, app, body, note)| Op::Add {
            other_label,
            assigns: vec![
                Assign::Tenant(tenant),
                Assign::App(app),
                Assign::Text(TextProp::Body, body),
                Assign::Text(TextProp::Note, note),
            ],
        })
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        3 => add(),
        6 => (any::<usize>(), assign()).prop_map(|(target, assign)| Op::Set { target, assign }),
        1 => (any::<usize>(), any::<bool>())
            .prop_map(|(target, other_label)| Op::Relabel { target, other_label }),
        1 => any::<usize>().prop_map(|target| Op::Delete { target }),
    ]
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        3 => prop::collection::vec(op(), 1..4).prop_map(Step::Write),
        5 => query().prop_map(Step::Read),
        2 => (op(), query()).prop_map(|(op, query)| Step::WriteThenRead(op, query)),
        2 => query().prop_map(Step::Cypher),
        1 => (query(), prop::collection::vec(op(), 1..3))
            .prop_map(|(query, ops)| Step::StalePlan(query, ops)),
        1 => Just(Step::DropRebuild),
        1 => (prop::collection::vec(op(), 1..6), query())
            .prop_map(|(ops, query)| Step::RebuildUnderWrites(ops, query)),
        1 => Just(Step::Audit),
    ]
}

pub fn scenario() -> impl Strategy<Value = Scenario> {
    (
        any::<bool>(),
        any::<bool>(),
        prop::collection::vec(add(), 0..12),
        prop::collection::vec(step(), 1..10),
    )
        .prop_map(|(tenant, app, initial, steps)| Scenario {
            prefilters: Prefilters { tenant, app },
            initial,
            steps,
        })
}

/// Cases per random test: `SUBSTRING_DIFFERENTIAL_CASES`, default 8.
pub fn cases() -> u32 {
    std::env::var("SUBSTRING_DIFFERENTIAL_CASES")
        .ok()
        .and_then(|cases| cases.parse().ok())
        .unwrap_or(8)
}

/// Runs generated scenarios; a failure shrinks to a minimal scenario.
pub fn run_random(name: &'static str, mode: Mode, coverage: Coverage, element: Element) {
    super::harness::on_runtime(name, move |runtime| {
        let mut runner = proptest::test_runner::TestRunner::new(proptest::test_runner::Config {
            cases: cases(),
            max_shrink_iters: 64,
            max_shrink_time: 300_000,
            failure_persistence: None,
            ..proptest::test_runner::Config::default()
        });
        runner
            .run(&scenario(), |scenario| {
                runtime.block_on(run_scenario(mode, coverage, element, &scenario));
                Ok(())
            })
            .unwrap_or_else(|failure| panic!("{mode:?} {coverage:?} {element:?}: {failure}"));
    });
}

/// The `tenant` and `app` prefilter values every fixed corpus covers.
pub fn all_scalars(values: [&'static str; 2]) -> Vec<Option<Scalar>> {
    vec![
        Some(Scalar::Str(values[0])),
        Some(Scalar::Str(values[1])),
        Some(Scalar::Int1),
        Some(Scalar::Float1),
        Some(Scalar::Null),
        Some(Scalar::NaN),
        Some(Scalar::Object),
        Some(Scalar::Oversized),
        None,
    ]
}
