//! Fixed corpora: the grep and `matches` contract shapes over every pattern
//! and prefilter value, and the write-size boundaries.

use db::error::{ActiveTextMutationResource, HelixDbError};
use helix_ast::batch;
use helix_ast::expr::Predicate;
use helix_ast::graph::NodeRef;
use helix_ast::query::QueryRequest;
use helix_ast::traversal;
use helix_ast::value::{PropertyInput, PropertyValue};

use super::harness::{Cost, Coverage, Mode, Pair, Prefilters};
use super::query::{
    Assign, Atom, Element, Filter, Grep, Op, Pattern, Query, Scalar, Source, Terminal, Text,
    TextProp,
};
use super::scenario::{all_scalars, run_scenario, Scenario, Step, REGEXES, TOKENS};

/// Texts from the grep contract fixture plus case-fold and digit edges.
const BODIES: &[&str] = &[
    "Patients were enrolled (NCT01234567) between March and May.",
    "The variant c.68_69delAG was found; also c.5266dupC.",
    "No variants. cX68_69delAG is a decoy.",
    "Café 😀 NCT07654321 and nct00000001.",
    "BRCA1 c.68_69delAG c.68_69delAG c.68_69delAG",
    "c.68_69delAG in a figure",
    "\u{212A}elvin and kelvin, STRASSE and Straße, ſtop, µs and μs",
    "digits ٣٤٥ and 345\u{3000}\u{3000}wide",
    "{\"user_id\": 42, \"error\": \"ERR-2048 timeout\"}\nconnection refused",
    "ab abc a.c abXc",
];

fn body(ordinal: usize) -> Option<Text> {
    match ordinal % (BODIES.len() + 4) {
        index if index < BODIES.len() => Some(Text::Str(BODIES[index].to_owned())),
        index if index == BODIES.len() => Some(Text::Int(42)),
        index if index == BODIES.len() + 1 => Some(Text::DateTime(1_700_000_000_000)),
        index if index == BODIES.len() + 2 => Some(Text::Array(vec![
            "NCT01234567".to_owned(),
            "olaparib".to_owned(),
        ])),
        _ => None,
    }
}

fn single(atom: Atom) -> Option<Filter> {
    Some(Filter::Atom(atom))
}

/// Tenant `t0` AND app `a0` AND `text`: the customer shape.
fn scoped(text: Atom) -> Option<Filter> {
    scoped_filter(Filter::Atom(text))
}

fn scoped_filter(text: Filter) -> Option<Filter> {
    Some(Filter::And(vec![
        Filter::Atom(Atom::Tenant(Scalar::Str("t0"), true)),
        Filter::Atom(Atom::App(Scalar::Str("a0"))),
        text,
    ]))
}

/// `pattern` matched in any of the text properties.
fn across(pattern: &Pattern) -> Filter {
    Filter::Or(
        [TextProp::Body, TextProp::Note, TextProp::Extra]
            .into_iter()
            .map(|property| Filter::Atom(Atom::Matches(property, pattern.clone())))
            .collect(),
    )
}

fn read(source: Source, filter: Option<Filter>, terminal: Terminal) -> Query {
    Query {
        source,
        filter,
        grep: None,
        terminal,
    }
}

fn label() -> Source {
    Source::Label { other: false }
}

fn patterns() -> Vec<Pattern> {
    REGEXES
        .iter()
        .flat_map(|regex| {
            [
                Pattern::regex(regex),
                Pattern::regex(regex).case_insensitive(),
            ]
        })
        .chain(TOKENS.iter().flat_map(|token| {
            [
                Pattern::literal(token),
                Pattern::literal(token).case_insensitive().param(),
            ]
        }))
        .collect()
}

/// Reads covering every pattern, prefilter value and composition.
fn reads() -> Vec<Query> {
    let mut reads = Vec::new();
    for pattern in patterns() {
        let matches = Atom::Matches(TextProp::Body, pattern.clone());
        reads.push(read(label(), single(matches.clone()), Terminal::Rows));
        reads.push(read(
            Source::Where,
            scoped(matches.clone()),
            Terminal::Project,
        ));
        // Grep keeps scope order and duplicates, and annotates.
        reads.push(Query {
            source: Source::Ids(vec![9, 3, 3, 0, 17, 5, 22, 1]),
            filter: None,
            grep: Some(Grep {
                other_label: false,
                property: TextProp::Body,
                pattern: pattern.clone(),
                order_by_match_count: false,
            }),
            terminal: Terminal::Project,
        });
        reads.push(Query {
            source: label(),
            filter: scoped(Atom::Contains(TextProp::Body, String::new(), false)),
            grep: Some(Grep {
                other_label: false,
                property: TextProp::Body,
                pattern,
                order_by_match_count: true,
            }),
            terminal: Terminal::Rows,
        });
    }
    for token in TOKENS {
        let needle = (*token).to_owned();
        let short = token.chars().take(2).collect::<String>();
        reads.push(read(
            label(),
            single(Atom::Contains(TextProp::Body, needle.clone(), false)),
            Terminal::Rows,
        ));
        reads.push(read(
            label(),
            scoped(Atom::Contains(TextProp::Body, short, true)),
            Terminal::Rows,
        ));
        reads.push(read(
            label(),
            single(Atom::StartsWith(TextProp::Body, needle.clone())),
            Terminal::Rows,
        ));
        reads.push(read(
            label(),
            single(Atom::EndsWith(TextProp::Body, needle)),
            Terminal::Rows,
        ));
    }
    let nct = || Atom::Matches(TextProp::Body, Pattern::regex(r"NCT\d{8}"));
    for tenant in all_scalars(["t0", "t1"]).into_iter().flatten() {
        for param in [false, true] {
            reads.push(read(
                label(),
                Some(Filter::And(vec![
                    Filter::Atom(Atom::Tenant(tenant.clone(), param)),
                    Filter::Atom(nct()),
                ])),
                Terminal::Rows,
            ));
        }
        reads.push(read(
            Source::Where,
            Some(Filter::And(vec![
                Filter::Atom(Atom::App(tenant.clone())),
                Filter::Atom(Atom::Tenant(tenant, false)),
                Filter::Atom(nct()),
            ])),
            Terminal::Count,
        ));
    }
    // One pattern across every text property, alone, scoped, and ANDed and
    // ORed with another: the all-strings customer shapes.
    let needles = [
        Pattern::regex(r"(?i)nct\d{8}"),
        Pattern::literal("TIMEOUT").case_insensitive(),
        Pattern::literal("decoy"),
        Pattern::literal("é extra"),
        Pattern::literal("straße").case_insensitive().param(),
        Pattern::regex(r"\p{Nd}{3}"),
    ];
    for (ordinal, pattern) in needles.iter().enumerate() {
        let other = &needles[(ordinal + 1) % needles.len()];
        reads.push(read(label(), Some(across(pattern)), Terminal::Rows));
        reads.push(read(
            Source::Where,
            scoped_filter(across(pattern)),
            Terminal::Project,
        ));
        reads.push(read(
            label(),
            Some(Filter::And(vec![across(pattern), across(other)])),
            Terminal::Rows,
        ));
        reads.push(read(
            label(),
            scoped_filter(Filter::Or(vec![across(pattern), across(other)])),
            Terminal::Rows,
        ));
    }
    for property in [TextProp::Note, TextProp::Extra] {
        reads.push(read(
            label(),
            single(Atom::Contains(property, "NCT".to_owned(), false)),
            Terminal::Rows,
        ));
        reads.push(read(
            label(),
            scoped(Atom::Contains(property, "extra".to_owned(), true)),
            Terminal::Project,
        ));
    }
    let deletion = || Atom::Matches(TextProp::Body, Pattern::regex(r"c\.\d+_\d+del[ACGT]+"));
    reads.extend([
        read(
            label(),
            Some(Filter::Not(Box::new(Filter::Atom(deletion())))),
            Terminal::Rows,
        ),
        read(
            label(),
            Some(Filter::Not(Box::new(Filter::Atom(Atom::Contains(
                TextProp::Body,
                "NCT".to_owned(),
                false,
            ))))),
            Terminal::Rows,
        ),
        read(
            label(),
            Some(Filter::Or(vec![
                Filter::Atom(nct()),
                Filter::Atom(Atom::Matches(TextProp::Note, Pattern::literal("decoy"))),
            ])),
            Terminal::Project,
        ),
        read(
            label(),
            Some(Filter::Or(vec![
                Filter::And(vec![
                    Filter::Atom(Atom::Tenant(Scalar::Str("t0"), false)),
                    Filter::Atom(nct()),
                ]),
                Filter::And(vec![
                    Filter::Atom(Atom::App(Scalar::Str("a1"))),
                    Filter::Atom(deletion()),
                ]),
            ])),
            Terminal::Rows,
        ),
        read(
            Source::Label { other: true },
            single(deletion()),
            Terminal::Rows,
        ),
        read(Source::Where, None, Terminal::Count),
    ]);
    reads
}

fn initial() -> Vec<Op> {
    let tenants = all_scalars(["t0", "t1"]);
    let apps = all_scalars(["a0", "a1"]);
    (0..42)
        .map(|ordinal| Op::Add {
            other_label: ordinal % 7 == 6,
            assigns: vec![
                Assign::Tenant(tenants[ordinal % tenants.len()].clone()),
                Assign::App(apps[(ordinal / 3) % apps.len()].clone()),
                Assign::Text(TextProp::Body, body(ordinal)),
                Assign::Text(
                    TextProp::Note,
                    (ordinal % 4 == 0)
                        .then(|| Text::Str(BODIES[(ordinal + 3) % BODIES.len()].to_owned())),
                ),
            ],
        })
        .collect()
}

/// Updates, tenant and app moves, String→Int, String→DateTime, new
/// properties, relabels and deletes.
fn churn() -> Vec<Op> {
    vec![
        Op::Set {
            target: 0,
            assign: Assign::Text(
                TextProp::Body,
                Some(Text::Str("now NCT99999999".to_owned())),
            ),
        },
        Op::Set {
            target: 1,
            assign: Assign::Text(TextProp::Body, Some(Text::Int(7))),
        },
        Op::Set {
            target: 2,
            assign: Assign::Text(TextProp::Body, Some(Text::DateTime(0))),
        },
        Op::Set {
            target: 3,
            assign: Assign::Text(TextProp::Body, None),
        },
        Op::Set {
            target: 4,
            assign: Assign::Tenant(Some(Scalar::Str("t1"))),
        },
        Op::Set {
            target: 5,
            assign: Assign::App(None),
        },
        Op::Set {
            target: 8,
            assign: Assign::Text(
                TextProp::Extra,
                Some(Text::Str("é extra NCT01234567".to_owned())),
            ),
        },
        Op::Relabel {
            target: 9,
            other_label: true,
        },
        Op::Relabel {
            target: 6,
            other_label: false,
        },
        Op::Delete { target: 10 },
        Op::Set {
            target: 11,
            assign: Assign::Text(
                TextProp::Body,
                Some(Text::Array(vec!["c.68_69delAG".to_owned()])),
            ),
        },
        Op::Add {
            other_label: false,
            assigns: vec![
                Assign::Tenant(Some(Scalar::Str("t0"))),
                Assign::App(Some(Scalar::Str("a0"))),
                Assign::Text(
                    TextProp::Body,
                    Some(Text::Str("fresh NCT12345678 c.1_2delA".to_owned())),
                ),
            ],
        },
        // The other text properties change too: String to Int, removed, and
        // a String added where none was.
        Op::Set {
            target: 12,
            assign: Assign::Text(TextProp::Note, Some(Text::Int(3))),
        },
        Op::Set {
            target: 16,
            assign: Assign::Text(TextProp::Note, None),
        },
        Op::Set {
            target: 13,
            assign: Assign::Text(
                TextProp::Extra,
                Some(Text::Str("timeout decoy é extra".to_owned())),
            ),
        },
        Op::Set {
            target: 8,
            assign: Assign::Text(TextProp::Extra, Some(Text::DateTime(5))),
        },
    ]
}

pub fn corpus() -> Scenario {
    let reads = reads();
    let nct = Query {
        source: label(),
        filter: scoped(Atom::Matches(TextProp::Body, Pattern::regex(r"NCT\d{8}"))),
        grep: None,
        terminal: Terminal::Project,
    };
    let mut steps = vec![Step::Audit];
    steps.extend(reads.iter().cloned().map(Step::Read));
    steps.extend(reads.iter().cloned().map(Step::Cypher));
    for (ordinal, op) in churn().into_iter().enumerate() {
        // Every write is also read in its own transaction.
        steps.push(Step::WriteThenRead(
            op,
            reads[ordinal * 7 % reads.len()].clone(),
        ));
        steps.push(Step::Read(nct.clone()));
    }
    steps.push(Step::Audit);
    steps.push(Step::StalePlan(nct.clone(), churn()));
    steps.extend(reads.iter().step_by(5).cloned().map(Step::Read));
    steps.push(Step::DropRebuild);
    steps.push(Step::Audit);
    // Every build stage sees a write: an add, an update, a move out of the
    // text, a delete, and so on.
    steps.push(Step::RebuildUnderWrites(churn(), nct.clone()));
    steps.push(Step::Audit);
    steps.extend(reads.iter().skip(2).step_by(5).cloned().map(Step::Read));
    Scenario {
        prefilters: Prefilters {
            tenant: true,
            app: false,
        },
        initial: initial(),
        steps,
    }
}

pub async fn run_corpus(mode: Mode, coverage: Coverage, element: Element) {
    let index_reads = run_scenario(mode, coverage, element, &corpus()).await;
    // Only an Active generation serves candidates: the corpus must have
    // read them there, or its equality checks never covered the index.
    match mode {
        Mode::Active | Mode::PublisherPaused => assert!(
            index_reads > 0,
            "{mode:?} {coverage:?} {element:?}: no filter read the index"
        ),
        Mode::NoIndex | Mode::Building | Mode::Aborting | Mode::Dropping => {
            assert_eq!(index_reads, 0, "{mode:?} {coverage:?} {element:?}")
        }
    }
}

const LARGE_TEXT_BYTES: usize = 3 * 1024 * 1024;

/// One write of over 8 MiB of indexed text commits, and its rows read back.
pub async fn large_text_batch(mode: Mode, coverage: Coverage) {
    let pair = Pair::open(
        mode,
        coverage,
        Element::Node,
        Prefilters {
            tenant: true,
            app: true,
        },
        Cost::PreferIndex,
    )
    .await;
    pair.enter_mode().await;
    let request = (0..3).fold(batch::write_batch(), |request, ordinal| {
        let text = format!("{}needle{ordinal}", "x".repeat(LARGE_TEXT_BYTES));
        request.var_as(
            &format!("d{ordinal}"),
            traversal::g().add_n(
                "Doc",
                vec![
                    ("tenant", PropertyInput::from("t0")),
                    ("app", PropertyInput::from("a0")),
                    ("body", PropertyInput::from(text)),
                ],
            ),
        )
    });
    pair.write(
        QueryRequest::write(request.returning(Vec::<String>::new())),
        "large batch",
    )
    .await
    .expect("a large text batch commits");
    for (needle, expected) in [("needle1", 1), ("xxxneedle", 3), ("needle3", 0)] {
        let query = Query {
            source: Source::Where,
            filter: scoped(Atom::Contains(TextProp::Body, needle.to_owned(), false)),
            grep: None,
            terminal: Terminal::Count,
        };
        let request = query.lower(
            Element::Node,
            &[],
            super::query::Window::Whole,
            Terminal::Count,
            super::query::ReadRequest,
        );
        let count = pair.rows(request, needle).await;
        assert_eq!(count, Ok(serde_json::json!(expected)), "{mode:?} {needle}");
    }
    pair.close().await;
}

/// The largest indexed String one property may hold.
const MAX_SUBSTRING_DOCUMENT_BYTES: usize = 4 * 1024 * 1024;

/// An indexed String over 4 MiB fails the write when the index exists and
/// commits when it does not; unindexed and non-String values never fail, nor
/// do several indexed values that are each within the limit.
pub async fn oversized_text(mode: Mode, coverage: Coverage, element: Element) {
    let pair = Pair::open(
        mode,
        coverage,
        element,
        Prefilters {
            tenant: false,
            app: false,
        },
        Cost::PreferIndex,
    )
    .await;
    let label = element.indexed_label();
    let add = |properties: Vec<(&'static str, PropertyValue)>| {
        let properties = properties
            .into_iter()
            .map(|(name, value)| (name, PropertyInput::Value(value)))
            .collect::<Vec<_>>();
        let write = match element {
            Element::Node => {
                batch::write_batch().var_as("added", traversal::g().add_n(label, properties))
            }
            Element::Edge => batch::write_batch()
                .var_as(
                    "from",
                    traversal::g().add_n("Anchor", Vec::<(&str, PropertyInput)>::new()),
                )
                .var_as(
                    "added",
                    traversal::g().n(NodeRef::var("from")).add_e(
                        label,
                        NodeRef::var("from"),
                        properties,
                    ),
                ),
        };
        QueryRequest::write(write.returning(Vec::<String>::new()))
    };
    let exact = "e".repeat(MAX_SUBSTRING_DOCUMENT_BYTES);
    // A multi-byte scalar crossing the limit: the limit counts bytes.
    let over = format!("{}é", "o".repeat(MAX_SUBSTRING_DOCUMENT_BYTES - 1));
    pair.enter_mode().await;
    let three = "t".repeat(3 * 1024 * 1024);
    for (ordinal, properties) in [
        vec![("body", PropertyValue::String(exact.clone()))],
        vec![("note", PropertyValue::String(over.clone()))],
        vec![(
            "body",
            PropertyValue::StringArray(vec![over.clone(), "NCT01234567".to_owned()]),
        )],
        // Two indexed values over 4 MiB together, each within it.
        vec![
            ("note", PropertyValue::String(three.clone())),
            ("extra", PropertyValue::String(three.clone())),
        ],
        vec![("body", PropertyValue::String(over.clone()))],
    ]
    .into_iter()
    .enumerate()
    {
        let refused = mode.has_index()
            && properties.iter().any(|(property, value)| {
                coverage.indexes(property)
                    && matches!(value, PropertyValue::String(text) if text.len() > MAX_SUBSTRING_DOCUMENT_BYTES)
            });
        if !refused {
            pair.write(add(properties), "accepted size")
                .await
                .unwrap_or_else(|code| {
                    panic!("{mode:?} {coverage:?} {element:?}: write {ordinal} commits: {code:?}")
                });
            continue;
        }
        let error = pair
            .write_subject(add(properties))
            .await
            .expect_err("indexed text over 4 MiB fails the write");
        assert!(
            matches!(
                error,
                HelixDbError::ActiveTextMutationLimitExceeded {
                    resource: ActiveTextMutationResource::SubstringDocumentBytes,
                    ..
                }
            ),
            "{mode:?} {coverage:?} {element:?}: write {ordinal}: {error}"
        );
    }
    // An update to oversized text fails the same way and leaves the old value.
    let updated = |text: String| {
        let write = match element {
            Element::Node => batch::write_batch().var_as(
                "updated",
                traversal::g()
                    .n_where(Predicate::eq("body", exact.clone()))
                    .set_property("body", text),
            ),
            Element::Edge => batch::write_batch().var_as(
                "updated",
                traversal::g()
                    .e_where(Predicate::eq("body", exact.clone()))
                    .set_property("body", text),
            ),
        };
        QueryRequest::write(write.returning(Vec::<String>::new()))
    };
    if mode.has_index() {
        assert!(matches!(
            pair.write_subject(updated(over.clone())).await,
            Err(HelixDbError::ActiveTextMutationLimitExceeded {
                resource: ActiveTextMutationResource::SubstringDocumentBytes,
                ..
            })
        ));
    } else {
        pair.write(updated(over.clone()), "no index accepts any update")
            .await
            .expect("without the index any size commits");
    }
    let count = |needle: &str| {
        let query = Query {
            source: Source::Label { other: false },
            filter: single(Atom::Contains(TextProp::Body, needle.to_owned(), false)),
            grep: None,
            terminal: Terminal::Count,
        };
        query.lower(
            element,
            &[],
            super::query::Window::Whole,
            Terminal::Count,
            super::query::ReadRequest,
        )
    };
    if mode.has_index() {
        // The baseline never saw the failed writes.
        for (needle, expected) in [("eee", 1), ("oé", 0)] {
            let count = pair.rows(count(needle), needle).await;
            assert_eq!(count, Ok(serde_json::json!(expected)), "{mode:?} {needle}");
        }
    } else {
        let count = pair.rows(count("oé"), "oversized").await;
        assert_eq!(count, Ok(serde_json::json!(2)));
    }
    pair.close().await;
}
