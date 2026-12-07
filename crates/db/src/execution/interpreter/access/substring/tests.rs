//! Substring filters return exactly the rows a scan of their scope returns,
//! whatever the index holds: stale, missing, pending or deleted documents,
//! dense or impossible patterns, limits, counts, write transactions, and a
//! definition the planner bound but the Active generation no longer has.

use std::sync::atomic::Ordering;
use std::sync::Arc;

use helix_ast::batch;
use helix_ast::error_code::QueryErrorCode;
use helix_ast::expr::Predicate;
use helix_ast::grep::GrepPattern;
use helix_ast::query::{QueryRequest, QueryValue};
use helix_ast::traversal::{self, ReadOnly, Traversal};
use helix_ast::value::PropertyValue;
use helix_grep::gram;
use helix_planner::catalog;

use super::super::super::test_support;
use super::collect::{self, GramTree, LeafGrams};
use super::memory::{MemoryGeneration, MemorySplit, MemorySubstringSource};
use super::{choose, leaf_cost, SubstringChoice, LOOKUP_COST, OPEN_COST, ROW_COST, SPLIT_FANOUT};
use crate::HelixDB;

fn resource_key() -> catalog::SubstringIndexKey {
    catalog::SubstringIndexKey::property(catalog::ElementKind::Node, "Resource", "payload").unwrap()
}

fn calls_key() -> catalog::SubstringIndexKey {
    catalog::SubstringIndexKey::property(catalog::ElementKind::Edge, "CALLS", "note").unwrap()
}

fn meta(key: &catalog::SubstringIndexKey) -> catalog::SubstringIndexMeta {
    catalog::IndexCatalogSnapshot::default()
        .with_substring(key.clone())
        .substring[key]
        .clone()
}

/// The payload of resource `index`: JSON-ish text with needles of several
/// densities, case variants, digits and non-ASCII text, or no text at all.
fn payload(index: u64) -> Option<PropertyValue> {
    let text = match index % 13 {
        0 => return None,
        1 => return Some(PropertyValue::I64(index as i64)),
        2 => format!(r#"{{"status":"timeout","id":"NCT{:08}"}}"#, index * 7),
        3 => format!(
            r#"{{"error":"TIMEOUT after {index}ms","code":"ERR-{:04}"}}"#,
            index
        ),
        4 => format!(
            r#"{{"trace":"{:08x}-{:04x}-4a1b","note":"Hazard Ratio {index}"}}"#,
            index * 2_654_435_761,
            index
        ),
        5 => format!("préfixe µg/kg Ⅻ {index} ſtraße timeout"),
        6 => format!("connection refused by peer {index}"),
        _ => format!(r#"{{"ok":true,"n":{index},"body":"lorem ipsum {index}"}}"#),
    };
    Some(PropertyValue::String(text))
}

fn text(value: &PropertyValue) -> Option<String> {
    let PropertyValue::String(text) = value else {
        return None;
    };
    Some(text.clone())
}

/// A database of `Resource` nodes with tenant and app equality indexes, and
/// `Other` nodes whose payloads match the same patterns.
struct Fixture {
    db: HelixDB,
    /// Live resources with their current payload.
    resources: Vec<(u64, Option<PropertyValue>)>,
}

const RESOURCES: u64 = 1_300;

/// Create one `label` node per property list, a hundred per request, and
/// return their IDs in order.
async fn add_nodes(
    db: &HelixDB,
    label: &str,
    nodes: Vec<Vec<(&'static str, PropertyValue)>>,
) -> Vec<u64> {
    let mut ids = Vec::new();
    for chunk in nodes.chunks(100) {
        let names = (0..chunk.len())
            .map(|index| format!("n{index}"))
            .collect::<Vec<_>>();
        let request =
            chunk
                .iter()
                .zip(&names)
                .fold(batch::write_batch(), |request, (properties, name)| {
                    request.var_as(
                        name.as_str(),
                        traversal::g().add_n(
                            label,
                            properties
                                .iter()
                                .map(|(key, value)| {
                                    (*key, helix_ast::value::PropertyInput::Value(value.clone()))
                                })
                                .collect::<Vec<_>>(),
                        ),
                    )
                });
        let created = db
            .query(QueryRequest::write(request.returning(names.clone())))
            .await
            .expect("node writes succeed");
        ids.extend(names.iter().map(|name| {
            let row = &created[name.as_str()];
            row.get(0).unwrap_or(row)["$id"].as_u64().unwrap()
        }));
    }
    ids
}

async fn fixture(name: &str) -> Fixture {
    let db = test_support::open_db_with_config(
        test_support::in_memory_config(name)
            .with_equality_index("Resource", "tenant")
            .with_equality_index("Resource", "app"),
    )
    .await;
    let payloads = (0..RESOURCES).map(payload).collect::<Vec<_>>();
    let nodes = (0..RESOURCES)
        .zip(&payloads)
        .map(|(index, payload)| {
            let mut properties = vec![
                ("tenant", PropertyValue::from(format!("t{}", index % 3))),
                ("app", PropertyValue::from(format!("a{}", index % 2))),
            ];
            properties.extend(payload.clone().map(|payload| ("payload", payload)));
            properties
        })
        .collect();
    let ids = add_nodes(&db, "Resource", nodes).await;
    add_nodes(
        &db,
        "Other",
        (0..40)
            .map(|index| {
                vec![
                    ("tenant", PropertyValue::from("t0")),
                    ("payload", payload(index * 13 + 2).unwrap()),
                ]
            })
            .collect(),
    )
    .await;
    Fixture {
        db,
        resources: ids.into_iter().zip(payloads).collect(),
    }
}

/// Write each payload to its resource, in one request.
async fn update(db: &HelixDB, updates: &[(u64, String)]) {
    let request =
        updates
            .iter()
            .enumerate()
            .fold(batch::write_batch(), |request, (index, (id, payload))| {
                request.var_as(
                    &format!("u{index}"),
                    traversal::g()
                        .n(helix_ast::graph::NodeRef::ids([*id]))
                        .set_property("payload", PropertyValue::from(payload.as_str())),
                )
            });
    db.query(QueryRequest::write(request))
        .await
        .expect("payload updates succeed");
}

async fn delete(db: &HelixDB, ids: &[u64]) {
    db.query(QueryRequest::write(
        batch::write_batch().var_as(
            "deleted",
            traversal::g()
                .n(helix_ast::graph::NodeRef::ids(ids.to_vec()))
                .drop(),
        ),
    ))
    .await
    .expect("deletes succeed");
}

/// Build the index of the fixture as the lifecycle would leave it after a
/// history of writes, apply more writes, and serve the generation.
///
/// - Three splits hold version 1 of every String payload.
/// - Twenty resources then change; a fourth split publishes ten of them, the
///   other ten stay queued. Their old documents stay in the first splits.
/// - Ten resources are deleted; their documents stay.
/// - Fifteen new resources are queued, unpublished.
async fn index(fixture: &mut Fixture) -> (Arc<MemorySubstringSource>, Arc<MemoryGeneration>) {
    let documents = fixture
        .resources
        .iter()
        .filter_map(|(id, payload)| Some((*id, 1, text(payload.as_ref()?)?)))
        .collect::<Vec<_>>();
    let mut splits = documents
        .chunks(documents.len().div_ceil(3))
        .map(<[_]>::to_vec)
        .collect::<Vec<_>>();
    let mut published = Vec::new();
    let mut pending = Vec::new();
    let mut updates = Vec::new();
    for (step, slot) in (0..20).zip((40..).step_by(37)) {
        let (id, _) = fixture.resources[slot];
        let new = format!(
            "rewritten {step} with fresh timeout and NCT{:08}",
            step * 11
        );
        fixture.resources[slot].1 = Some(PropertyValue::from(new.as_str()));
        updates.push((id, new.clone()));
        match step % 2 {
            0 => published.push((id, 2, new)),
            _ => pending.push(id),
        }
    }
    update(&fixture.db, &updates).await;
    splits.push(published);
    let deleted = (5..).step_by(101).take(10).collect::<Vec<usize>>();
    delete(
        &fixture.db,
        &deleted
            .iter()
            .map(|slot| fixture.resources[*slot].0)
            .collect::<Vec<_>>(),
    )
    .await;
    fixture.resources = fixture
        .resources
        .iter()
        .enumerate()
        .filter(|(slot, _)| !deleted.contains(slot))
        .map(|(_, resource)| resource.clone())
        .collect();
    let late = (0..15)
        .map(|index| PropertyValue::from(format!("late timeout ERR-{:04} {index}", 9000 + index)))
        .collect::<Vec<_>>();
    let ids = add_nodes(
        &fixture.db,
        "Resource",
        late.iter()
            .enumerate()
            .map(|(index, payload)| {
                vec![
                    ("tenant", PropertyValue::from("t0")),
                    ("app", PropertyValue::from(format!("a{}", index % 2))),
                    ("payload", payload.clone()),
                ]
            })
            .collect(),
    )
    .await;
    pending.extend(&ids);
    fixture
        .resources
        .extend(ids.into_iter().zip(late.into_iter().map(Some)));
    let generation = MemoryGeneration::build(gram::Scheme::V1, splits, pending);
    let source = Arc::new(MemorySubstringSource::default());
    source.activate(
        &resource_key(),
        meta(&resource_key()),
        Arc::clone(&generation),
    );
    (source, generation)
}

async fn read(
    db: &HelixDB,
    traversal: Traversal<impl traversal::TraversalState, ReadOnly>,
    params: &[(&str, &str)],
) -> serde_json::Value {
    let request = params.iter().fold(
        QueryRequest::read(
            batch::read_batch()
                .var_as("rows", traversal)
                .returning(["rows"]),
        ),
        |request, (name, value)| {
            request.with_parameter_value(*name, QueryValue::String((*value).to_owned()))
        },
    );
    db.query(request)
        .await
        .unwrap_or_else(|error| panic!("read fails: {error}"))["rows"]
        .clone()
}

fn resources() -> Traversal<traversal::OnNodes, ReadOnly> {
    traversal::g().n_with_label("Resource")
}

/// Each case: a predicate and its parameters.
fn cases() -> Vec<(Predicate, Vec<(&'static str, &'static str)>)> {
    let scoped = |predicate| {
        Predicate::and(vec![
            Predicate::eq("tenant", "t0"),
            Predicate::eq("app", "a1"),
            predicate,
        ])
    };
    vec![
        (Predicate::contains("payload", "timeout"), vec![]),
        (scoped(Predicate::contains("payload", "timeout")), vec![]),
        (scoped(Predicate::contains("payload", "zzqqzz")), vec![]),
        (
            Predicate::matches("payload", GrepPattern::regex(r"NCT\d{8}")),
            vec![],
        ),
        (
            scoped(Predicate::matches(
                "payload",
                GrepPattern::regex(r"err-\d{4}").case_insensitive(),
            )),
            vec![],
        ),
        (
            Predicate::matches(
                "payload",
                GrepPattern::literal("TIMEOUT").case_insensitive(),
            ),
            vec![],
        ),
        (
            Predicate::matches("payload", GrepPattern::regex(r"(?i)hazard ratio \d+")),
            vec![],
        ),
        (
            Predicate::matches(
                "payload",
                GrepPattern::literal("STRASSE").case_insensitive(),
            ),
            vec![],
        ),
        (Predicate::contains("payload", "µg/kg Ⅻ"), vec![]),
        (Predicate::starts_with("payload", "connection"), vec![]),
        (Predicate::ends_with("payload", "timeout"), vec![]),
        (
            Predicate::or(vec![
                Predicate::contains("payload", "refused"),
                Predicate::matches("payload", GrepPattern::regex(r"ERR-9\d{3}")),
            ]),
            vec![],
        ),
        (
            Predicate::and(vec![
                Predicate::contains("payload", "timeout"),
                Predicate::matches("payload", GrepPattern::regex(r"NCT0*\d+")),
                Predicate::eq("app", "a0"),
            ]),
            vec![],
        ),
        // A dense pattern: hex runs are everywhere in a trace id.
        (
            Predicate::matches("payload", GrepPattern::regex(r"[0-9a-f]{8}-")),
            vec![],
        ),
        // No trigram: the conjunct cannot narrow, the filter scans.
        (Predicate::contains("payload", "ab"), vec![]),
        (
            scoped(Predicate::contains_param("payload", "needle")),
            vec![("needle", "timeout")],
        ),
        (
            Predicate::matches("payload", GrepPattern::regex_param("pattern")),
            vec![("pattern", r"ERR-\d{4}")],
        ),
        // Not indexable: a negation narrows nothing.
        (
            Predicate::not(Predicate::contains("payload", "timeout")),
            vec![],
        ),
    ]
}

fn ids(rows: &serde_json::Value) -> Vec<u64> {
    rows.as_array()
        .unwrap_or_else(|| panic!("rows are an array: {rows}"))
        .iter()
        .map(|row| row["$id"].as_u64().unwrap())
        .collect()
}

/// The rows of every case with and without the index, as ID lists, limited
/// windows and counts.
async fn answers(db: &HelixDB) -> Vec<serde_json::Value> {
    let mut answers = Vec::new();
    for (predicate, params) in cases() {
        answers.push(read(db, resources().where_(predicate.clone()), &params).await);
        answers.push(read(db, resources().where_(predicate.clone()).limit(5), &params).await);
        answers.push(
            read(
                db,
                resources().where_(predicate.clone()).range(3, 9),
                &params,
            )
            .await,
        );
        answers.push(read(db, resources().where_(predicate.clone()).count(), &params).await);
    }
    answers
}

#[tokio::test(flavor = "multi_thread")]
async fn candidates_return_exactly_the_rows_of_a_scan() {
    let mut fixture = fixture("substring-candidates-equal-scan").await;
    let (source, generation) = index(&mut fixture).await;

    let scanned = answers(&fixture.db).await;
    fixture
        .db
        .install_substring_test_indexes(source.clone(), [resource_key()]);
    let indexed = answers(&fixture.db).await;
    assert_eq!(indexed.len(), scanned.len());
    for (case, (indexed, scanned)) in indexed.iter().zip(&scanned).enumerate() {
        assert_eq!(indexed, scanned, "case {case}: {:?}", cases()[case / 4].0);
    }
    assert!(
        generation.opens.load(Ordering::Relaxed) > 0,
        "selective patterns read the index"
    );

    // The expected rows of one case, from the fixture's own record of every
    // live payload, in ID order.
    let expected = fixture
        .resources
        .iter()
        .filter(|(_, payload)| {
            payload
                .as_ref()
                .and_then(text)
                .is_some_and(|text| text.contains("timeout"))
        })
        .map(|(id, _)| *id)
        .collect::<Vec<_>>();
    let rows = read(
        &fixture.db,
        resources().where_(Predicate::contains("payload", "timeout")),
        &[],
    )
    .await;
    assert_eq!(ids(&rows), expected);
    fixture.db.close().await.unwrap();
}

/// Counts read the rows the row path reads: index candidates when the index
/// serves the filter, each one verified, so a count is the length of its
/// rows. The needles are rare: `ERR-9...` is only in pending resources,
/// `fresh timeout` in rewritten ones, half of them pending, and a stale
/// document of each rewritten resource still holds its old text.
#[tokio::test(flavor = "multi_thread")]
async fn counts_read_the_index_and_count_exactly_the_rows() {
    let mut fixture = fixture("substring-counts").await;
    let (source, generation) = index(&mut fixture).await;
    fixture
        .db
        .install_substring_test_indexes(source, [resource_key()]);
    let shapes = [
        (
            resources().where_(Predicate::contains("payload", "refused by")),
            vec![],
        ),
        (
            resources().where_(Predicate::matches(
                "payload",
                GrepPattern::regex(r"ERR-9\d{3}"),
            )),
            vec![],
        ),
        (
            resources().where_(Predicate::matches(
                "payload",
                GrepPattern::literal_param("needle"),
            )),
            vec![("needle", "fresh timeout")],
        ),
        (
            resources().grep("Resource", "payload", GrepPattern::literal("refused by")),
            vec![],
        ),
        (
            resources().grep(
                "Resource",
                "payload",
                GrepPattern::regex_param("pattern").case_insensitive(),
            ),
            vec![("pattern", r"err-9\d{3}")],
        ),
        // A pull retain over the substring rows: the window keeps the
        // second filter out of the substring residual.
        (
            resources()
                .where_(Predicate::contains("payload", "timeout"))
                .limit(1_000)
                .where_(Predicate::eq("app", "a1")),
            vec![],
        ),
    ];
    for (rows, params) in shapes {
        let before = generation.opens.load(Ordering::Relaxed);
        let expected = ids(&read(&fixture.db, rows.clone(), &params).await).len();
        let read_rows = generation.opens.load(Ordering::Relaxed);
        assert!(read_rows > before, "rows read the index: {rows:?}");
        assert!(expected > 0, "{rows:?}");
        let count = read(&fixture.db, rows.clone().count(), &params).await;
        assert_eq!(count, serde_json::json!(expected), "{rows:?}");
        assert!(
            generation.opens.load(Ordering::Relaxed) > read_rows,
            "the count reads the index: {rows:?}"
        );
        // A window counts within the same rows.
        let limited = read(&fixture.db, rows.clone().limit(3).count(), &params).await;
        assert_eq!(limited, serde_json::json!(expected.min(3)), "{rows:?}");
    }
    // Pending resources only: every one is counted though no split holds it.
    let pending = read(
        &fixture.db,
        resources()
            .where_(Predicate::contains("payload", "late timeout"))
            .count(),
        &[],
    )
    .await;
    assert_eq!(pending, serde_json::json!(15));
    fixture.db.close().await.unwrap();
}

/// Without an Active generation of the planned definition (a build not yet
/// done, a drop, a recreate) a count verifies its scope, as rows do.
#[tokio::test(flavor = "multi_thread")]
async fn counts_without_a_serving_generation_verify_their_scope() {
    let mut fixture = fixture("substring-counts-fallback").await;
    let (source, generation) = index(&mut fixture).await;
    let predicate = || Predicate::contains("payload", "refused by");
    let scanned = read(&fixture.db, resources().where_(predicate()).count(), &[]).await;
    fixture
        .db
        .install_substring_test_indexes(source.clone(), [resource_key()]);
    let mut recreated = meta(&resource_key());
    recreated.index_id = helix_planner::ir::NonEmptyString::new("substring:recreated").unwrap();
    source.activate(&resource_key(), recreated, Arc::clone(&generation));
    assert_eq!(
        read(&fixture.db, resources().where_(predicate()).count(), &[]).await,
        scanned
    );
    source.deactivate(&resource_key());
    assert_eq!(
        read(&fixture.db, resources().where_(predicate()).count(), &[]).await,
        scanned
    );
    assert_eq!(generation.opens.load(Ordering::Relaxed), 0);
    fixture.db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_small_limit_is_served_by_the_prefix_without_reading_the_index() {
    let mut fixture = fixture("substring-prefix").await;
    let (source, generation) = index(&mut fixture).await;
    fixture
        .db
        .install_substring_test_indexes(source, [resource_key()]);
    // A common pattern: the first rows of the scope already hold the limit.
    let rows = read(
        &fixture.db,
        resources()
            .where_(Predicate::matches("payload", GrepPattern::regex(r"\d{2}")))
            .limit(3),
        &[],
    )
    .await;
    assert_eq!(ids(&rows).len(), 3);
    assert_eq!(generation.opens.load(Ordering::Relaxed), 0);
    // A rare one reads it.
    let rows = read(
        &fixture.db,
        resources()
            .where_(Predicate::contains("payload", "ERR-9014"))
            .limit(3),
        &[],
    )
    .await;
    assert_eq!(ids(&rows).len(), 1);
    assert_eq!(generation.opens.load(Ordering::Relaxed), 1);
    fixture.db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_definition_the_active_generation_does_not_have_scans() {
    let mut fixture = fixture("substring-stale-definition").await;
    let (source, generation) = index(&mut fixture).await;
    fixture
        .db
        .install_substring_test_indexes(source.clone(), [resource_key()]);
    let predicate = Predicate::contains("payload", "refused by");
    let expected = read(&fixture.db, resources().where_(predicate.clone()), &[]).await;
    assert_eq!(generation.opens.load(Ordering::Relaxed), 1);

    // A drop and recreate: the Active generation is another index.
    let mut recreated = meta(&resource_key());
    recreated.index_id = helix_planner::ir::NonEmptyString::new("substring:recreated").unwrap();
    source.activate(&resource_key(), recreated, Arc::clone(&generation));
    assert_eq!(
        read(&fixture.db, resources().where_(predicate.clone()), &[]).await,
        expected
    );
    // No Active generation at all.
    source.deactivate(&resource_key());
    assert_eq!(
        read(&fixture.db, resources().where_(predicate), &[]).await,
        expected
    );
    assert_eq!(generation.opens.load(Ordering::Relaxed), 1);
    fixture.db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_write_request_verifies_its_scope_and_sees_its_own_writes() {
    let mut fixture = fixture("substring-write-request").await;
    let (source, generation) = index(&mut fixture).await;
    fixture
        .db
        .install_substring_test_indexes(source, [resource_key()]);
    let created = fixture
        .db
        .query(QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "created",
                    traversal::g().add_n(
                        "Resource",
                        vec![(
                            "payload",
                            helix_ast::value::PropertyInput::from("unique needle qqxx"),
                        )],
                    ),
                )
                .var_as(
                    "found",
                    resources().where_(Predicate::contains("payload", "needle qqxx")),
                )
                .var_as(
                    "counted",
                    resources()
                        .where_(Predicate::contains("payload", "needle qqxx"))
                        .count(),
                )
                .returning(["created", "found", "counted"]),
        ))
        .await
        .expect("write request succeeds");
    assert_eq!(ids(&created["found"]), ids(&created["created"]));
    assert_eq!(created["counted"], serde_json::json!(1));
    assert_eq!(generation.opens.load(Ordering::Relaxed), 0);
    fixture.db.close().await.unwrap();
}

/// A write request's substring filter over a label reads the label row with
/// its conflict dependency, as every label-wide read does: a concurrent
/// create of any node of the label aborts it, matching or not.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_request_depends_on_its_whole_label_scope() {
    use super::super::super::{context, ExecutionContext};
    use helix_planner::planning;
    let db = test_support::open_db_with_config(test_support::in_memory_config(
        "substring-write-label-scope",
    ))
    .await;
    add_nodes(
        &db,
        "Resource",
        vec![vec![("payload", PropertyValue::from("a needle here"))]],
    )
    .await;
    let source = Arc::new(MemorySubstringSource::default());
    source.activate(
        &resource_key(),
        meta(&resource_key()),
        MemoryGeneration::build(gram::Scheme::V1, Vec::new(), std::iter::empty()),
    );
    db.install_substring_test_indexes(source, [resource_key()]);
    let request = batch::write_batch()
        .var_as(
            "found",
            resources().where_(Predicate::contains("payload", "needle")),
        )
        .var_as(
            "created",
            traversal::g().add_n(
                "Other",
                Vec::<(String, helix_ast::value::PropertyInput)>::new(),
            ),
        )
        .returning(["found"]);
    let params = context::ParamBindings::default();
    // The handle's prepared planner contexts add the test index; this one is
    // built directly, so it adds it here.
    let mut planner = db.planner_context(params.clone());
    planner.indexes = planner.indexes.with_substring(resource_key());
    let plan = planning::plan_write_batch(&request, &planner).unwrap();
    let planned = format!("{plan:?}");
    assert!(planned.contains("Substring"), "{planned}");
    let mut ctx = ExecutionContext::new(&db, params);
    ctx.enable_request_write_scope().await.unwrap();
    ctx.execute_steps(
        plan.steps(),
        plan.execution_order(),
        plan.root(),
        plan.execution_program(),
    )
    .await
    .unwrap();
    add_nodes(
        &db,
        "Resource",
        vec![vec![("payload", PropertyValue::from("no match"))]],
    )
    .await;
    let error = ctx.commit_request_write_scope().await.unwrap_err();
    assert!(error.is_transaction_conflict(), "{error}");
    db.close().await.unwrap();
}

async fn run_invalid_pattern(db: &HelixDB) -> crate::Result<serde_json::Value> {
    db.query(
        QueryRequest::read(
            batch::read_batch()
                .var_as(
                    "rows",
                    resources().where_(Predicate::matches(
                        "payload",
                        GrepPattern::regex_param("pattern"),
                    )),
                )
                .returning(["rows"]),
        )
        .with_parameter_value("pattern", QueryValue::String("(".to_owned())),
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn an_invalid_parameter_pattern_fails_as_the_scan_fails() {
    let mut fixture = fixture("substring-invalid-parameter").await;
    let (source, _) = index(&mut fixture).await;
    let scanned = run_invalid_pattern(&fixture.db)
        .await
        .unwrap_err()
        .to_string();
    fixture
        .db
        .install_substring_test_indexes(source, [resource_key()]);
    assert_eq!(
        run_invalid_pattern(&fixture.db)
            .await
            .unwrap_err()
            .to_string(),
        scanned
    );
    fixture.db.close().await.unwrap();
}

/// A grep behind a filter no index serves fails with an invalid pattern as
/// it fails without the index, even when the filter keeps no row: the step
/// compiles its pattern on empty input. So the error does not depend on the
/// order of the joined filter's conjuncts; the planner test
/// `a_filter_no_index_serves_joins_the_grep_step_behind_it` guards that order.
async fn filtered_invalid_greps(db: &HelixDB) -> Vec<Result<serde_json::Value, QueryErrorCode>> {
    let mut answers = Vec::new();
    for filter in [Predicate::has_key("payload"), Predicate::has_key("absent")] {
        let grep = resources().where_(filter).grep(
            "Resource",
            "payload",
            GrepPattern::regex_param("pattern"),
        );
        for request in [
            batch::read_batch().var_as("rows", grep.clone()),
            batch::read_batch().var_as("rows", grep.count()),
        ] {
            answers.push(
                db.query(
                    QueryRequest::read(request.returning(["rows"]))
                        .with_parameter_value("pattern", QueryValue::String("(".to_owned())),
                )
                .await
                .map_err(|error| error.error_code()),
            );
        }
    }
    answers
}

#[tokio::test(flavor = "multi_thread")]
async fn an_invalid_grep_pattern_behind_a_filter_fails_as_the_scan_fails() {
    let mut fixture = fixture("substring-invalid-filtered-grep").await;
    let (source, _) = index(&mut fixture).await;
    let scanned = filtered_invalid_greps(&fixture.db).await;
    assert!(
        scanned
            .iter()
            .all(|answer| answer == &Err(QueryErrorCode::InvalidGrepPattern)),
        "{scanned:?}"
    );
    fixture
        .db
        .install_substring_test_indexes(source, [resource_key()]);
    assert_eq!(filtered_invalid_greps(&fixture.db).await, scanned);
    fixture.db.close().await.unwrap();
}

/// Every position the index can serve (`where(matches)`, `grep`,
/// `where(F).grep`) under rows, count, exists and `limit(0)`, on a scope with
/// rows and on one without, given an invalid pattern, literal or bound
/// parameter: `(position, answer)`.
async fn invalid_pattern_positions(
    db: &HelixDB,
) -> Vec<(String, Result<serde_json::Value, QueryErrorCode>)> {
    let mut answers = Vec::new();
    for (pattern, parameter) in [
        (GrepPattern::regex("("), None),
        (GrepPattern::regex_param("pattern"), Some("(")),
        (GrepPattern::regex_param("pattern"), Some("x*")),
    ] {
        for scope in [Predicate::has_key("payload"), Predicate::has_key("absent")] {
            let scoped = || resources().where_(scope.clone());
            for (position, shape) in [
                (
                    "where",
                    scoped().where_(Predicate::matches("payload", pattern.clone())),
                ),
                (
                    "grep",
                    scoped().grep("Resource", "payload", pattern.clone()),
                ),
                (
                    "filtered_grep",
                    scoped().where_(Predicate::has_key("tenant")).grep(
                        "Resource",
                        "payload",
                        pattern.clone(),
                    ),
                ),
            ] {
                for (terminal, request) in [
                    ("rows", batch::read_batch().var_as("r", shape.clone())),
                    (
                        "count",
                        batch::read_batch().var_as("r", shape.clone().count()),
                    ),
                    (
                        "exists",
                        batch::read_batch().var_as("r", shape.clone().exists()),
                    ),
                    (
                        "limit_0",
                        batch::read_batch().var_as("r", shape.clone().limit(0)),
                    ),
                ] {
                    let request = QueryRequest::read(request.returning(["r"]));
                    let request = match parameter {
                        Some(value) => request
                            .with_parameter_value("pattern", QueryValue::String(value.to_owned())),
                        None => request,
                    };
                    answers.push((
                        format!("{position}/{terminal}/{scope:?}/{parameter:?}"),
                        db.query(request).await.map_err(|error| error.error_code()),
                    ));
                }
            }
        }
    }
    answers
}

/// An invalid pattern fails every position the index can serve with
/// `invalid_grep_pattern`, whatever the terminal and whether the scope has
/// rows, before any candidate is read: the planner rejects it, so the index
/// changes nothing.
#[tokio::test(flavor = "multi_thread")]
async fn invalid_patterns_fail_at_plan_time_with_and_without_the_index() {
    let mut fixture = fixture("substring-invalid-plan-time").await;
    let (source, generation) = index(&mut fixture).await;
    let scanned = invalid_pattern_positions(&fixture.db).await;
    assert!(
        scanned
            .iter()
            .all(|(_, answer)| answer == &Err(QueryErrorCode::InvalidGrepPattern)),
        "{scanned:?}"
    );
    fixture
        .db
        .install_substring_test_indexes(source, [resource_key()]);
    assert_eq!(invalid_pattern_positions(&fixture.db).await, scanned);
    assert_eq!(generation.opens.load(Ordering::Relaxed), 0);
    fixture.db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_split_of_another_schema_is_corruption_not_an_empty_result() {
    let mut fixture = fixture("substring-corrupt-split").await;
    let (source, _) = index(&mut fixture).await;
    let mut schema = tantivy::schema::Schema::builder();
    schema.add_u64_field(
        crate::search::substring::split::ENTITY_ID_FIELD,
        tantivy::schema::NumericOptions::default()
            .set_indexed()
            .set_fast(),
    );
    schema.add_text_field("body", tantivy::schema::TEXT);
    let index = tantivy::Index::create_in_ram(schema.build());
    index
        .writer_with_num_threads::<tantivy::TantivyDocument>(1, 15_000_000)
        .unwrap()
        .commit()
        .unwrap();
    let foreign = MemoryGeneration::with_splits(
        vec![Arc::new(MemorySplit::from_index(&index))],
        Vec::<u64>::new(),
    );
    source.activate(&resource_key(), meta(&resource_key()), foreign);
    fixture
        .db
        .install_substring_test_indexes(source, [resource_key()]);
    let error = fixture
        .db
        .query(QueryRequest::read(
            batch::read_batch()
                .var_as(
                    "rows",
                    resources().where_(Predicate::contains("payload", "refused by")),
                )
                .returning(["rows"]),
        ))
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("substring split schema"),
        "{error}"
    );
    fixture.db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn grep_steps_keep_their_rows_and_matches_with_the_index() {
    let mut fixture = fixture("substring-grep-step").await;
    let (source, generation) = index(&mut fixture).await;
    // Behind the label, and behind a filter no index serves, which joins
    // the step's pattern.
    let greps = || {
        [
            GrepPattern::regex(r"ERR-\d{4}"),
            GrepPattern::literal("timeout").case_insensitive(),
            GrepPattern::regex(r"[0-9a-f]{8}-"),
            GrepPattern::literal("refused by"),
        ]
        .into_iter()
        .flat_map(|pattern| {
            [
                resources().grep("Resource", "payload", pattern.clone()),
                resources()
                    .where_(Predicate::has_key("payload"))
                    .grep("Resource", "payload", pattern),
            ]
        })
        .collect::<Vec<_>>()
    };
    let mut scanned = Vec::new();
    for grep in greps() {
        scanned.push((
            read(&fixture.db, grep.clone(), &[]).await,
            read(&fixture.db, grep.count(), &[]).await,
        ));
    }
    fixture
        .db
        .install_substring_test_indexes(source, [resource_key()]);
    for (grep, (rows, count)) in greps().into_iter().zip(scanned) {
        assert_eq!(read(&fixture.db, grep.clone(), &[]).await, rows);
        assert_eq!(read(&fixture.db, grep.count(), &[]).await, count);
        assert_eq!(count, serde_json::json!(ids(&rows).len()));
    }
    // A rare pattern behind the filter reads the index for rows and count.
    let filtered = || {
        resources().where_(Predicate::has_key("payload")).grep(
            "Resource",
            "payload",
            GrepPattern::literal("refused by"),
        )
    };
    let opens = generation.opens.load(Ordering::Relaxed);
    read(&fixture.db, filtered(), &[]).await;
    read(&fixture.db, filtered().count(), &[]).await;
    assert_eq!(generation.opens.load(Ordering::Relaxed), opens + 2);
    assert!(generation.opens.load(Ordering::Relaxed) > 0);
    fixture.db.close().await.unwrap();
}

/// Edge filters, their counts, and a grep behind an edge filter no index
/// serves return the rows of a scan, and rows and count read the index. The
/// `kind` equality makes an index-only set scope, small enough that the cost
/// rule would verify it, so the index is preferred whenever it serves.
#[tokio::test(flavor = "multi_thread")]
async fn edge_filters_return_the_rows_of_a_scan() {
    let db = test_support::open_db_with_config(
        test_support::in_memory_config("substring-edges").with_edge_equality_index("CALLS", "kind"),
    )
    .await;
    let hub = test_support::add_node_with_properties(&db, "Service", Vec::new()).await;
    let mut documents = Vec::new();
    for index in 0..600_u64 {
        let target = test_support::add_node_with_properties(&db, "Service", Vec::new()).await;
        let note = payload(index).filter(|payload| matches!(payload, PropertyValue::String(_)));
        let properties = note
            .clone()
            .map(|note| ("note", note))
            .into_iter()
            .chain([("kind", PropertyValue::from(format!("k{}", index % 3)))])
            .collect();
        let id =
            test_support::add_edge_with_properties(&db, hub, target, "CALLS", properties).await;
        if let Some(PropertyValue::String(note)) = note {
            documents.push((id, 1, note));
        }
    }
    let generation = MemoryGeneration::build(gram::Scheme::V1, vec![documents], Vec::<u64>::new());
    let source = Arc::new(MemorySubstringSource::default());
    source.activate(&calls_key(), meta(&calls_key()), Arc::clone(&generation));
    let calls = || traversal::g().e_with_label("CALLS");
    let shapes = || {
        [
            calls().where_(Predicate::contains("note", "refused by")),
            calls().where_(Predicate::matches("note", GrepPattern::regex(r"NCT\d{8}"))),
            calls().where_(Predicate::contains("note", "zzqqzz")),
            calls().where_(Predicate::and(vec![
                Predicate::eq("kind", "k1"),
                Predicate::contains("note", "refused by"),
            ])),
            calls().where_(Predicate::has_key("note")).grep(
                "CALLS",
                "note",
                GrepPattern::literal("refused by"),
            ),
        ]
    };
    let mut scanned = Vec::new();
    for shape in shapes() {
        scanned.push(read(&db, shape, &[]).await);
    }
    assert!(scanned[3].as_array().is_some_and(|rows| !rows.is_empty()));
    assert!(scanned[4].as_array().is_some_and(|rows| !rows.is_empty()));
    db.install_substring_test_indexes(source, [calls_key()]);
    db.prefer_substring_index_for_lifecycle_testing();
    for (shape, scanned) in shapes().into_iter().zip(scanned) {
        let opens = generation.opens.load(Ordering::Relaxed);
        assert_eq!(read(&db, shape.clone(), &[]).await, scanned, "{shape:?}");
        let read_rows = generation.opens.load(Ordering::Relaxed);
        assert!(read_rows > opens, "edge rows read the index: {shape:?}");
        assert_eq!(
            read(&db, shape.clone().count(), &[]).await,
            serde_json::json!(ids(&scanned).len()),
            "{shape:?}"
        );
        assert!(
            generation.opens.load(Ordering::Relaxed) > read_rows,
            "an edge count reads the index: {shape:?}"
        );
    }
    db.close().await.unwrap();
}

/// A leaf's splits are read at once up to the fan-out, the CPUs and the
/// splits it has: a two-split leaf on a large box costs half its serial
/// cost, never an eighth. Pending entities add one row each.
#[test]
fn a_leaf_costs_its_splits_read_in_parallel_and_its_pending_rows() {
    let split = LOOKUP_COST * 6 + OPEN_COST;
    assert_eq!(leaf_cost(2, 6, 0, 64), split);
    assert_eq!(leaf_cost(2, 6, 0, 1), split * 2);
    let many = u32::try_from(SPLIT_FANOUT * 4).unwrap();
    assert_eq!(
        leaf_cost(SPLIT_FANOUT * 4, 6, 0, 64),
        split * many / u32::try_from(SPLIT_FANOUT).unwrap()
    );
    assert_eq!(leaf_cost(SPLIT_FANOUT * 4, 6, 0, 2), split * many / 2);
    assert_eq!(leaf_cost(0, 6, 0, 64), std::time::Duration::ZERO);
    assert_eq!(leaf_cost(2, 6, 3, 64), split + ROW_COST * 3);
    // Counts past u32 saturate rather than wrap.
    assert!(leaf_cost(usize::MAX, usize::MAX, u64::MAX, 64) > leaf_cost(1 << 20, 1 << 20, 0, 64));
}

#[test]
fn the_cost_rule_scans_small_scopes_and_prefixes_large_ones() {
    // Three splits of a five-gram literal.
    let index = leaf_cost(3, 5, 0, 64);
    assert_eq!(index, LOOKUP_COST * 5 + OPEN_COST);
    assert_eq!(choose(10, index), SubstringChoice::Scan);
    let SubstringChoice::Index { prefix } = choose(200_000, index) else {
        panic!("a large scope reads the index");
    };
    assert_eq!(
        prefix,
        (index.as_nanos().div_ceil(ROW_COST.as_nanos())) as u64
    );
    // Exactly as costly is a scan: the index must win.
    let rows = index.as_nanos().div_ceil(ROW_COST.as_nanos()) as u64;
    assert_eq!(
        choose(rows - 1, index),
        SubstringChoice::Scan,
        "{rows} rows"
    );
}

fn tree(query: &str) -> GramTree {
    let LeafGrams::Tree(tree) = LeafGrams::new(
        &gram::plan_pattern(helix_grep::Pattern {
            kind: helix_grep::PatternKind::Regex,
            text: query,
            case_insensitive: false,
        })
        .unwrap(),
    ) else {
        panic!("{query} plans grams");
    };
    tree
}

#[test]
fn long_literals_look_up_a_spread_subset_of_their_grams() {
    let literal = "abcdefghijklmnopqrstuvwxyz0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";
    let grams = LeafGrams::new(&gram::GramQuery::literal(literal, false));
    assert_eq!(grams.lookups(), collect::MAX_LOOKUP_GRAMS);
    let short = LeafGrams::new(&gram::GramQuery::literal("abcdef", false));
    assert_eq!(short.lookups(), 4);
    assert_eq!(
        LeafGrams::new(&gram::GramQuery::literal("ab", false)),
        LeafGrams::Everything
    );
    assert_eq!(LeafGrams::new(&gram::GramQuery::None), LeafGrams::Nothing);
}

fn split(documents: &[(u64, &str)]) -> MemorySplit {
    let built = crate::search::substring::split::build_split(
        gram::Scheme::V1,
        documents.iter().map(|(entity_id, text)| {
            crate::search::substring::split::SubstringSplitDocument {
                entity_id: *entity_id,
                logical_version: 1,
                grams: gram::index_grams(text),
            }
        }),
    )
    .unwrap()
    .unwrap();
    MemorySplit::open(built.bytes)
}

#[test]
fn splits_collect_every_document_a_plan_matches_and_prune_by_frequency() {
    use super::SubstringSplit;
    let split = split(&[
        (10, "trial NCT01234567 timeout"),
        (11, "trial NCT76543210"),
        (12, "no identifier, a timeout"),
        (13, "NCT1 too short"),
    ]);
    let searcher = split.searcher();
    let fields = crate::search::substring::split::SubstringSplitFields::of(
        searcher.schema(),
        gram::Scheme::V1,
    )
    .unwrap();
    let run = |query: &str| {
        let tree = tree(query);
        let terms = collect::term_pass(&searcher, fields, &tree).unwrap();
        let entities = terms
            .cut
            .as_ref()
            .map(|cut| {
                collect::postings_pass(&searcher, fields, cut, &(10..14).collect(), None, || Ok(()))
                    .unwrap()
                    .iter()
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        (
            terms.docs,
            terms.estimate,
            entities.into_iter().collect::<Vec<_>>(),
        )
    };
    assert_eq!(run(r"NCT\d{8}"), (4, 2, vec![10, 11]));
    assert_eq!(run("timeout|NCT7"), (4, 3, vec![10, 11, 12]));
    // A gram no document holds proves the plan empty from the dictionary.
    let terms = collect::term_pass(&searcher, fields, &tree("qqzzqq")).unwrap();
    assert_eq!((terms.estimate, terms.cut), (0, None));
}

#[test]
fn conjunctions_keep_only_their_rarest_operands() {
    // Nine distinct grams, each rarer than the last: the eight rarest stay.
    let texts = (0..20_u64)
        .map(|entity| {
            let words = [
                "aaaq", "bbbq", "cccq", "dddq", "eeeq", "fffq", "gggq", "hhhq", "iiiq",
            ];
            let text = words
                .iter()
                .enumerate()
                .filter(|(rank, _)| entity as usize <= 2 * rank + 2)
                .map(|(_, word)| *word)
                .collect::<Vec<_>>()
                .join(" ");
            (entity, text)
        })
        .collect::<Vec<_>>();
    let documents = texts
        .iter()
        .map(|(entity, text)| (*entity, text.as_str()))
        .collect::<Vec<_>>();
    use super::SubstringSplit;
    let split = split(&documents);
    let searcher = split.searcher();
    let fields = crate::search::substring::split::SubstringSplitFields::of(
        searcher.schema(),
        gram::Scheme::V1,
    )
    .unwrap();
    let query = tree("aaaq.*bbbq.*cccq.*dddq.*eeeq.*fffq.*gggq.*hhhq.*iiiq");
    let terms = collect::term_pass(&searcher, fields, &query).unwrap();
    let Some(GramTree::And(kept)) = &terms.cut else {
        panic!("a conjunction stays one: {:?}", terms.cut);
    };
    assert!(kept.len() <= collect::RAREST_CONJUNCTS);
    let entities = collect::postings_pass(
        &searcher,
        fields,
        terms.cut.as_ref().unwrap(),
        &(0..20).collect(),
        None,
        || Ok(()),
    )
    .unwrap();
    // Every document holding all nine words is still collected.
    let full = documents
        .iter()
        .filter(|(_, text)| text.split(' ').count() == 9)
        .map(|(entity, _)| *entity)
        .collect::<Vec<_>>();
    assert!(full.iter().all(|entity| entities.contains(*entity)));
}

#[test]
fn postings_keep_only_the_scope_under_the_budget_and_stop_when_cancelled() {
    use super::SubstringSplit;
    // Spread over many containers so collecting them all needs real memory.
    let texts = (0..10_000_u64)
        .map(|entity| (entity << 16, "a timeout here".to_string()))
        .collect::<Vec<_>>();
    let documents = texts
        .iter()
        .map(|(entity, text)| (*entity, text.as_str()))
        .collect::<Vec<_>>();
    let split = split(&documents);
    let searcher = split.searcher();
    let fields = crate::search::substring::split::SubstringSplitFields::of(
        searcher.schema(),
        gram::Scheme::V1,
    )
    .unwrap();
    let terms = collect::term_pass(&searcher, fields, &tree("timeout")).unwrap();
    let cut = terms.cut.as_ref().unwrap();
    let everything = documents.iter().map(|(entity, _)| *entity).collect();
    let pass = |scope: &roaring::RoaringTreemap,
                budget: Option<&crate::query_resources::Budget>,
                check: &dyn Fn() -> crate::error::Result<()>| {
        collect::postings_pass(&searcher, fields, cut, scope, budget, check)
    };

    // Only in-scope entities are collected.
    let scope = [0, 5 << 16, 9_999 << 16, 1].into_iter().collect();
    let found = pass(&scope, None, &|| Ok(())).unwrap();
    assert_eq!(
        found.iter().collect::<Vec<_>>(),
        vec![0, 5 << 16, 9_999 << 16]
    );

    // The whole label fits a large budget, which the result keeps charged.
    let budget = crate::query_resources::Budget::new(256 * 1024 * 1024);
    let found = pass(&everything, Some(&budget), &|| Ok(())).unwrap();
    assert_eq!(found.len(), 10_000);
    assert!(budget.available() < 256 * 1024 * 1024);
    drop(found);
    assert_eq!(budget.available(), 256 * 1024 * 1024);

    // A small budget fails the read instead of growing past it, and releases
    // what the partial set held.
    let budget = crate::query_resources::Budget::new(1024 * 1024);
    assert!(matches!(
        pass(&everything, Some(&budget), &|| Ok(())),
        Err(crate::error::HelixDbError::QueryMemoryLimitExceeded)
    ));
    assert_eq!(budget.available(), 1024 * 1024);

    // A cancelled request stops between blocks of matching documents.
    let checks = std::cell::Cell::new(0);
    let cancelled = pass(&everything, None, &|| {
        checks.set(checks.get() + 1);
        Err(crate::error::HelixDbError::QueryDeadlineExceeded)
    });
    assert!(matches!(
        cancelled,
        Err(crate::error::HelixDbError::QueryDeadlineExceeded)
    ));
    assert_eq!(checks.get(), 1);
}

async fn cypher(
    db: &HelixDB,
    text: &str,
    parameters: serde_json::Value,
) -> crate::cypher::Response {
    db.cypher(
        serde_json::from_value(serde_json::json!({"query": text, "parameters": parameters}))
            .unwrap(),
    )
    .await
    .unwrap_or_else(|error| panic!("{text}: {error}"))
}

#[tokio::test(flavor = "multi_thread")]
async fn cypher_string_predicates_return_the_rows_of_a_scan() {
    let mut fixture = fixture("substring-cypher").await;
    let (source, generation) = index(&mut fixture).await;
    let statements = [
        "MATCH (r:Resource) WHERE r.payload CONTAINS 'timeout' RETURN id(r) ORDER BY id(r)",
        "MATCH (r:Resource) WHERE r.tenant = 't0' AND r.app = 'a1' \
         AND r.payload CONTAINS $needle RETURN id(r) ORDER BY id(r)",
        "MATCH (r:Resource) WHERE r.payload =~ '.*NCT\\\\d{8}.*' RETURN id(r) ORDER BY id(r)",
        "MATCH (r:Resource) WHERE r.payload =~ '(?i)late timeout err-9\\\\d{3} \\\\d+' \
         RETURN id(r) ORDER BY id(r)",
        "MATCH (r:Resource) WHERE r.payload STARTS WITH 'connection' RETURN id(r) ORDER BY id(r)",
        "MATCH (r:Resource) WHERE r.payload ENDS WITH 'timeout' RETURN id(r) ORDER BY id(r)",
        "MATCH (r:Resource) WHERE r.payload CONTAINS 'timeout' RETURN count(r)",
        "MATCH (r:Resource) WHERE r.payload CONTAINS 'refused' RETURN id(r) LIMIT 2",
    ];
    let parameters = serde_json::json!({"needle": "timeout"});
    let mut scanned = Vec::new();
    for statement in statements {
        scanned.push(
            cypher(&fixture.db, statement, parameters.clone())
                .await
                .rows,
        );
    }
    fixture
        .db
        .install_substring_test_indexes(source, [resource_key()]);
    for (statement, scanned) in statements.into_iter().zip(scanned) {
        let response = cypher(&fixture.db, statement, parameters.clone()).await;
        assert_eq!(response.rows, scanned, "{statement}");
    }
    assert!(generation.opens.load(Ordering::Relaxed) > 0);
    let response = cypher(&fixture.db, statements[0], parameters).await;
    let timings = response
        .resources
        .commit
        .substring
        .expect("the request reports its substring filters");
    assert_eq!(timings.index + timings.scan, 1);
    fixture.db.close().await.unwrap();
}

fn all_strings_key() -> catalog::SubstringIndexKey {
    catalog::SubstringIndexKey::try_new(
        catalog::ElementKind::Node,
        "Resource",
        catalog::SubstringSource::AllStrings,
    )
    .unwrap()
}

/// The `name` and `owner` of resource `index`: Strings, a number, or absent.
fn name(index: u64) -> Option<PropertyValue> {
    match index % 7 {
        0 => None,
        1 => Some(PropertyValue::I64(index as i64)),
        2 => Some(PropertyValue::from(format!("Checkout Service {index}"))),
        3 => Some(PropertyValue::from(format!("gateway-{index}-timeout"))),
        _ => Some(PropertyValue::from(format!("svc{index}"))),
    }
}

fn owner(index: u64) -> Option<PropertyValue> {
    match index % 5 {
        0 => Some(PropertyValue::from(format!("team-{} refused", index % 11))),
        1 => Some(PropertyValue::DateTime(index as i64)),
        2 => Some(PropertyValue::StringArray(vec!["refused".to_owned()])),
        _ => None,
    }
}

/// Resources with three text properties, an all-strings index over them and
/// a property index on `payload`, as the lifecycle would leave them: one
/// stale published version of a later rewritten resource, a pending one, and
/// a resource whose `name` turned from a String into a number after it was
/// published.
async fn all_strings_fixture(
    name_prefix: &str,
) -> (
    HelixDB,
    Arc<MemorySubstringSource>,
    Arc<MemoryGeneration>,
    Arc<MemoryGeneration>,
) {
    let db = test_support::open_db_with_config(
        test_support::in_memory_config(name_prefix)
            .with_equality_index("Resource", "tenant")
            .with_equality_index("Resource", "app"),
    )
    .await;
    let rows = (0..RESOURCES)
        .map(|index| {
            let mut properties = vec![
                ("tenant", PropertyValue::from(format!("t{}", index % 3))),
                ("app", PropertyValue::from(format!("a{}", index % 2))),
            ];
            properties.extend(name(index).map(|value| ("name", value)));
            properties.extend(payload(index).map(|value| ("payload", value)));
            properties.extend(owner(index).map(|value| ("owner", value)));
            properties
        })
        .collect::<Vec<_>>();
    let ids = add_nodes(&db, "Resource", rows.clone()).await;
    // The all-strings document of each row: its String values, joined.
    let joined = |properties: &[(&str, PropertyValue)]| {
        let strings = properties
            .iter()
            .filter_map(|(_, value)| text(value))
            .collect::<Vec<_>>();
        (!strings.is_empty()).then(|| strings.join("\n"))
    };
    let documents = ids
        .iter()
        .zip(&rows)
        .filter_map(|(id, properties)| Some((*id, 1, joined(properties)?)))
        .collect::<Vec<_>>();
    let payloads = ids
        .iter()
        .zip(&rows)
        .filter_map(|(id, properties)| {
            let (_, payload) = properties.iter().find(|(key, _)| *key == "payload")?;
            Some((*id, 1, text(payload)?))
        })
        .collect::<Vec<_>>();
    // After publication: one resource gains a String `extra`, which stays
    // queued; one loses its String `name` to a number (published).
    let gained = ids[3];
    let lost = ids[10];
    db.query(QueryRequest::write(
        batch::write_batch()
            .var_as(
                "gained",
                traversal::g()
                    .n(helix_ast::graph::NodeRef::ids([gained]))
                    .set_property("extra", PropertyValue::from("late extra qqvvzz")),
            )
            .var_as(
                "lost",
                traversal::g()
                    .n(helix_ast::graph::NodeRef::ids([lost]))
                    .set_property("name", PropertyValue::I64(5)),
            ),
    ))
    .await
    .expect("late writes succeed");
    let lost_document = rows[10]
        .iter()
        .filter(|(key, _)| *key != "name")
        .filter_map(|(_, value)| text(value))
        .collect::<Vec<_>>()
        .join("\n");
    let all = MemoryGeneration::build(
        gram::Scheme::V1,
        vec![
            documents[..documents.len() / 2].to_vec(),
            documents[documents.len() / 2..].to_vec(),
            vec![(lost, 2, lost_document)],
        ],
        [gained],
    );
    let property = MemoryGeneration::build(gram::Scheme::V1, vec![payloads], Vec::<u64>::new());
    let source = Arc::new(MemorySubstringSource::default());
    source.activate(
        &all_strings_key(),
        meta(&all_strings_key()),
        Arc::clone(&all),
    );
    source.activate(
        &resource_key(),
        meta(&resource_key()),
        Arc::clone(&property),
    );
    (db, source, all, property)
}

fn all_strings_cases() -> Vec<Predicate> {
    let ci = |property: &str, needle: &str| {
        Predicate::matches(property, GrepPattern::literal(needle).case_insensitive())
    };
    let across = |needle: &str| {
        Predicate::or(
            ["name", "payload", "owner", "extra"]
                .into_iter()
                .map(|property| ci(property, needle))
                .collect(),
        )
    };
    let scoped = |predicate| {
        Predicate::and(vec![
            Predicate::eq("tenant", "t0"),
            Predicate::eq("app", "a1"),
            predicate,
        ])
    };
    vec![
        Predicate::contains("name", "Checkout"),
        Predicate::contains("owner", "refused"),
        Predicate::contains("extra", "qqvvzz"),
        Predicate::contains("name", "gateway-10-"),
        across("timeout"),
        scoped(across("timeout")),
        scoped(across("REFUSED")),
        Predicate::and(vec![across("timeout"), across("gateway")]),
        Predicate::and(vec![
            Predicate::contains("payload", "timeout"),
            Predicate::matches("name", GrepPattern::regex(r"gateway-\d+")),
        ]),
        Predicate::or(vec![
            Predicate::contains("payload", "refused by"),
            ci("owner", "TEAM-3"),
        ]),
        scoped(Predicate::or(vec![
            Predicate::and(vec![ci("name", "checkout"), ci("payload", "timeout")]),
            Predicate::contains("extra", "late extra"),
        ])),
        // A needle no row holds anywhere.
        across("zzqqxxyy"),
        // A dotted name walks into objects: never an index leaf.
        Predicate::contains("payload.status", "timeout"),
    ]
}

#[tokio::test(flavor = "multi_thread")]
async fn all_strings_candidates_return_exactly_the_rows_of_a_scan() {
    let (db, source, all, property) = all_strings_fixture("substring-all-strings").await;
    let read_all = |db: HelixDB| async move {
        let mut answers = Vec::new();
        for predicate in all_strings_cases() {
            answers.push(read(&db, resources().where_(predicate.clone()), &[]).await);
            answers.push(read(&db, resources().where_(predicate.clone()).limit(4), &[]).await);
            answers.push(read(&db, resources().where_(predicate).count(), &[]).await);
        }
        (db, answers)
    };
    let (db, scanned) = read_all(db).await;
    db.install_substring_test_indexes(source, [all_strings_key(), resource_key()]);
    let (db, indexed) = read_all(db).await;
    for (case, (indexed, scanned)) in indexed.iter().zip(&scanned).enumerate() {
        assert_eq!(
            indexed,
            scanned,
            "case {case}: {:?}",
            all_strings_cases()[case / 3]
        );
    }
    assert!(all.opens.load(Ordering::Relaxed) > 0);
    assert!(property.opens.load(Ordering::Relaxed) > 0);
    // The queued `extra` and the retired `name` are found exactly.
    let extra = read(
        &db,
        resources().where_(Predicate::contains("extra", "qqvvzz")),
        &[],
    )
    .await;
    assert_eq!(ids(&extra).len(), 1);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn leaves_on_one_index_read_its_splits_once() {
    let (db, source, all, property) = all_strings_fixture("substring-merged-leaves").await;
    db.install_substring_test_indexes(source, [all_strings_key(), resource_key()]);
    let ci = |property: &str, needle: &str| {
        Predicate::matches(property, GrepPattern::literal(needle).case_insensitive())
    };
    let opens = |generation: &MemoryGeneration| generation.opens.load(Ordering::Relaxed);
    // Different needles on properties without their own index: one
    // all-strings plan.
    let predicate = Predicate::and(vec![
        Predicate::or(vec![ci("name", "gateway"), ci("owner", "team-1")]),
        Predicate::or(vec![ci("name", "timeout"), ci("extra", "timeout")]),
    ]);
    read(&db, resources().where_(predicate), &[]).await;
    assert_eq!((opens(&all), opens(&property)), (1, 0));
    // A property index leaf beside them is its own plan.
    let predicate = Predicate::and(vec![
        Predicate::contains("payload", "refused by"),
        Predicate::or(vec![ci("name", "svc1"), ci("owner", "refused")]),
    ]);
    read(&db, resources().where_(predicate), &[]).await;
    assert_eq!((opens(&all), opens(&property)), (2, 1));
    db.close().await.unwrap();
}

#[test]
fn merged_plans_keep_every_operand() {
    let gram = |text: &str| {
        let gram::GramQuery::Gram(gram) = gram::GramQuery::literal(text, false) else {
            panic!("{text} is one gram");
        };
        GramTree::Gram(gram)
    };
    let (a, b, c) = (gram("abc"), gram("bcd"), gram("cde"));
    let tree = |tree: GramTree| LeafGrams::Tree(tree);
    // Conjunctions flatten, drop repeats and the operands that narrow
    // nothing; one operand that matches nothing empties them.
    assert_eq!(
        LeafGrams::and(vec![
            tree(GramTree::And(vec![a.clone(), b.clone()])),
            tree(b.clone()),
            LeafGrams::Everything,
            tree(c.clone()),
        ]),
        tree(GramTree::And(vec![a.clone(), b.clone(), c.clone()]))
    );
    assert_eq!(
        LeafGrams::and(vec![tree(a.clone()), LeafGrams::Nothing]),
        LeafGrams::Nothing
    );
    assert_eq!(
        LeafGrams::and(vec![LeafGrams::Everything]),
        LeafGrams::Everything
    );
    assert_eq!(
        LeafGrams::and(vec![tree(a.clone()), tree(a.clone())]),
        tree(a.clone())
    );
    // Disjunctions flatten and drop repeats and operands that match
    // nothing; one that narrows nothing makes them narrow nothing.
    assert_eq!(
        LeafGrams::or(vec![
            tree(GramTree::Or(vec![a.clone(), b.clone()])),
            tree(a.clone()),
            LeafGrams::Nothing,
            tree(GramTree::And(vec![b.clone(), c.clone()])),
        ]),
        tree(GramTree::Or(vec![
            a.clone(),
            b.clone(),
            GramTree::And(vec![b.clone(), c.clone()])
        ]))
    );
    assert_eq!(
        LeafGrams::or(vec![tree(a.clone()), LeafGrams::Everything]),
        LeafGrams::Everything
    );
    assert_eq!(
        LeafGrams::or(vec![LeafGrams::Nothing, LeafGrams::Nothing]),
        LeafGrams::Nothing
    );
    assert_eq!(LeafGrams::or(vec![tree(c.clone())]), tree(c));
}

#[tokio::test(flavor = "multi_thread")]
async fn cypher_disjunctions_across_properties_read_the_all_strings_index() {
    let (db, source, all, _) = all_strings_fixture("substring-cypher-all-strings").await;
    let statements = [
        "MATCH (r:Resource) WHERE r.tenant = 't0' AND r.app = 'a1' \
         AND (r.name =~ '(?i).*TIMEOUT.*' OR r.payload =~ '(?i).*timeout.*' \
         OR r.owner =~ '(?i).*timeout.*') RETURN id(r) ORDER BY id(r)",
        "MATCH (r:Resource) WHERE (r.name CONTAINS 'gateway' OR r.owner CONTAINS 'refused') \
         AND (r.payload CONTAINS $needle OR r.name CONTAINS $needle) RETURN id(r) ORDER BY id(r)",
        "MATCH (r:Resource) WHERE r.extra CONTAINS 'qqvvzz' OR r.name STARTS WITH 'Checkout' \
         RETURN id(r) ORDER BY id(r)",
        // One branch reads no index: the disjunction narrows nothing.
        "MATCH (r:Resource) WHERE r.name CONTAINS 'gateway' OR r.tenant = 't1' \
         RETURN count(r)",
        "MATCH (r:Resource) WHERE r.name CONTAINS 'zzqqxxyy' OR r.payload CONTAINS 'zzqqxxyy' \
         RETURN count(r)",
    ];
    let parameters = serde_json::json!({"needle": "timeout"});
    let mut scanned = Vec::new();
    for statement in statements {
        scanned.push(cypher(&db, statement, parameters.clone()).await.rows);
    }
    db.install_substring_test_indexes(source, [all_strings_key(), resource_key()]);
    for (statement, scanned) in statements.into_iter().zip(scanned) {
        let response = cypher(&db, statement, parameters.clone()).await;
        assert_eq!(response.rows, scanned, "{statement}");
    }
    assert!(all.opens.load(Ordering::Relaxed) > 0);
    db.close().await.unwrap();
}

mod soundness {
    //! Every document a pattern matches is a candidate of the splits that
    //! hold it, whatever the cuts drop, for random text over case orbits,
    //! digits of several scripts and white space.

    use proptest::prelude::*;

    use super::*;

    const ALPHABET: &[&str] = &[
        "a", "b", "k", "s", "A", "B", "K", "S", "\u{212A}", "ſ", "é", "É", "1", "2", "٣", " ",
        "\t", "-", "x", "y",
    ];

    fn text() -> impl Strategy<Value = String> {
        proptest::collection::vec(proptest::sample::select(ALPHABET), 0..80)
            .prop_map(|pieces| pieces.concat())
    }

    /// A regex piece: a literal run, a class, a repetition or an
    /// alternation.
    fn piece() -> impl Strategy<Value = String> {
        prop_oneof![
            // No member of the alphabet is a regex metacharacter.
            proptest::collection::vec(proptest::sample::select(ALPHABET), 1..6)
                .prop_map(|pieces| pieces.concat()),
            Just(r"\d".to_owned()),
            Just(r"\s".to_owned()),
            Just("[ab]".to_owned()),
            Just("[a-z]".to_owned()),
            Just(".".to_owned()),
            Just("(ab|ks|xy)".to_owned()),
            Just("k?".to_owned()),
            Just("s+".to_owned()),
            Just(r"\d{2,3}".to_owned()),
        ]
    }

    #[derive(Debug, Clone)]
    enum Needle {
        /// A slice of one document, so many cases match.
        Slice {
            doc: usize,
            start: usize,
            len: usize,
        },
        Regex(Vec<String>),
    }

    fn needle() -> impl Strategy<Value = (Needle, bool)> {
        (
            prop_oneof![
                (0..40_usize, 0..80_usize, 1..70_usize)
                    .prop_map(|(doc, start, len)| Needle::Slice { doc, start, len }),
                proptest::collection::vec(piece(), 1..6).prop_map(Needle::Regex),
            ],
            any::<bool>(),
        )
    }

    fn pattern(needle: &Needle, docs: &[String]) -> (helix_grep::PatternKind, String) {
        match needle {
            Needle::Slice { doc, start, len } => {
                let chars = docs[doc % docs.len()].chars().collect::<Vec<_>>();
                let start = start % chars.len().max(1);
                let text = chars.iter().skip(start).take(*len).collect::<String>();
                (helix_grep::PatternKind::Literal, text)
            }
            Needle::Regex(pieces) => (helix_grep::PatternKind::Regex, pieces.concat()),
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(512))]

        #[test]
        fn split_candidates_hold_every_matching_document(
            docs in proptest::collection::vec(text(), 1..40),
            (needle, case_insensitive) in needle(),
            split_count in 1_usize..4,
        ) {
            let (kind, text) = pattern(&needle, &docs);
            let pattern = helix_grep::Pattern { kind, text: &text, case_insensitive };
            let Ok(matcher) = helix_grep::Matcher::compile(pattern) else {
                // The evaluator rejects it; the filter never reads the index.
                return Ok(());
            };
            let grams = LeafGrams::new(&gram::plan_pattern(pattern).unwrap());
            let matching = docs
                .iter()
                .enumerate()
                .filter(|(_, doc)| matcher.is_match(doc))
                .map(|(entity, _)| entity as u64)
                .collect::<Vec<_>>();
            let tree = match grams {
                LeafGrams::Everything => return Ok(()),
                LeafGrams::Nothing => {
                    prop_assert!(matching.is_empty());
                    return Ok(());
                }
                LeafGrams::Tree(tree) => tree,
            };
            let mut candidates = roaring::RoaringTreemap::new();
            let documents = docs
                .iter()
                .enumerate()
                .map(|(entity, doc)| (entity as u64, doc.as_str()))
                .collect::<Vec<_>>();
            for chunk in documents.chunks(documents.len().div_ceil(split_count)) {
                use super::super::SubstringSplit;
                let split = split(chunk);
                let searcher = split.searcher();
                let fields = crate::search::substring::split::SubstringSplitFields::of(
                    searcher.schema(),
                    gram::Scheme::V1,
                )
                .unwrap();
                let terms = collect::term_pass(&searcher, fields, &tree).unwrap();
                if let Some(cut) = &terms.cut {
                    let scope = (0..docs.len() as u64).collect();
                    candidates |=
                        &*collect::postings_pass(&searcher, fields, cut, &scope, None, || Ok(()))
                            .unwrap();
                }
            }
            for entity in matching {
                prop_assert!(
                    candidates.contains(entity),
                    "document {entity} {:?} matches {text:?} (case-insensitive: \
                     {case_insensitive}) but is no candidate of {tree:?}",
                    docs[entity as usize]
                );
            }
        }
    }
}
