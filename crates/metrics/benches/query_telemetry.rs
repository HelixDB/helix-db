//! Cost of recording one native query in telemetry: the redacted canonical
//! query, then the `query.execute` event built from it.

use std::hint::black_box;

use criterion::{criterion_group, criterion_main, Criterion};
use helix_ast::prelude::*;
use helix_metrics::query;

/// A Neo4j-migration-style write: `nodes` inserts, each with a
/// `dimensions`-float embedding literal.
fn write_batch_request(nodes: usize, dimensions: usize) -> QueryRequest {
    let batch = (0..nodes).fold(write_batch(), |batch, node| {
        let embedding = (0..dimensions)
            .map(|index| (node * dimensions + index) as f32 / 7.0)
            .collect::<Vec<_>>();
        batch.var_as(
            &format!("n{node}"),
            g().add_n(
                "Document",
                vec![
                    ("neo4j_id", PropertyInput::from(format!("4:abc:{node}"))),
                    ("title", PropertyInput::from(format!("title {node}"))),
                    ("rank", PropertyInput::from(node as i64)),
                    ("embedding", PropertyInput::from(embedding)),
                ],
            ),
        )
    });
    QueryRequest::write(batch.returning(["n0"]))
}

fn read_request() -> QueryRequest {
    QueryRequest::read(
        read_batch()
            .var_as(
                "users",
                g().n_with_label_where("User", Predicate::eq("email", "a@example.com"))
                    .limit(10_usize)
                    .value_map(Some(vec!["$id", "email"])),
            )
            .returning(["users"]),
    )
}

fn record(request: &QueryRequest) -> query::QueryEvent {
    query::QueryEvent::now(
        Some(query::QueryName::new("bench").expect("query name")),
        query::CanonicalQuery::from_telemetry_serializable(request.query())
            .expect("canonical query"),
        match request.request_type() {
            QueryRequestType::Read => query::QueryType::Read,
            QueryRequestType::Write => query::QueryType::Write,
        },
        42,
        query::RequestContext::default(),
        query::QueryOutcome::Succeeded {
            warnings: Vec::new(),
        },
        None,
    )
}

fn query_telemetry(c: &mut Criterion) {
    for (name, request) in [
        ("write_64x1536", write_batch_request(64, 1536)),
        ("read_small", read_request()),
    ] {
        let mut group = c.benchmark_group(name);
        group.bench_function("canonical_query", |bencher| {
            bencher.iter(|| {
                query::CanonicalQuery::from_telemetry_serializable(black_box(&request).query())
            });
        });
        group.bench_function("canonical_query_and_event", |bencher| {
            bencher.iter(|| record(black_box(&request)).into_telemetry());
        });
        group.finish();
    }
}

criterion_group!(benches, query_telemetry);
criterion_main!(benches);
