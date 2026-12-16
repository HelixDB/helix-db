use super::{database, run};
use db::cypher;
use serde_json::json;

fn request(text: &str, parameters: serde_json::Value) -> cypher::Request {
    serde_json::from_value(json!({"query": text, "parameters": parameters})).unwrap()
}

/// `id(n) = v` and `id(n) IN [...]` read the named nodes directly. Each result
/// equals the same query written so that it scans, and pattern validation
/// still rejects nodes of another label, deleted nodes and missing IDs.
#[tokio::test]
async fn id_predicates_read_nodes_directly_with_scan_semantics() {
    let db = database().await;
    run(
        &db,
        "UNWIND range(0, 199) AS i CREATE (:Item {k: i})-[:R]->(:Other {k: i})",
    )
    .await;
    let ids = |label: &str, k: i64| {
        let db = &db;
        let text = format!("MATCH (n:{label} {{k: {k}}}) RETURN id(n) AS id");
        async move { run(db, &text).await.rows[0][0].as_i64().unwrap() }
    };
    let item = ids("Item", 7).await;
    let other = ids("Other", 7).await;
    let deleted = ids("Item", 9).await;
    run(&db, "MATCH (n:Item {k: 9}) DETACH DELETE n").await;
    let missing = 1_000_000;
    for (text, parameters) in [
        (
            "MATCH (n:Item) WHERE id(n) = $id RETURN n.k AS k",
            json!({"id": item}),
        ),
        (
            "MATCH (n:Item) WHERE id(n) = $id RETURN n.k AS k",
            json!({"id": other}),
        ),
        (
            "MATCH (n) WHERE id(n) = $id RETURN n.k AS k",
            json!({"id": other}),
        ),
        (
            "MATCH (n:Item) WHERE id(n) IN $ids RETURN n.k AS k ORDER BY k",
            json!({"ids": [item, other, deleted, missing]}),
        ),
        (
            "MATCH (n:Item) WHERE id(n) = $id RETURN n.k AS k",
            json!({"id": null}),
        ),
        (
            "MATCH (n:Item) WHERE id(n) = $id RETURN n.k AS k",
            json!({"id": -1}),
        ),
        (
            "MATCH (n:Item)-[:R]->(m) WHERE id(n) = $id RETURN m.k AS k",
            json!({"id": item}),
        ),
    ] {
        let direct = db
            .cypher(request(text, parameters.clone()))
            .await
            .unwrap_or_else(|error| panic!("{text}: {error}"));
        // `+ 0` makes the WHERE fallible, so the reference scans the label.
        let scanned = db
            .cypher(request(
                &text.replace("id(n)", "(id(n) + 0)"),
                parameters.clone(),
            ))
            .await
            .unwrap();
        assert_eq!(direct.rows, scanned.rows, "{text} {parameters}");
    }
    let direct = db
        .cypher(request(
            "MATCH (n:Item) WHERE id(n) = $id RETURN n.k AS k",
            json!({"id": item}),
        ))
        .await
        .unwrap();
    assert_eq!(direct.rows, vec![vec![json!(7)]]);
    assert!(
        direct.resources.reads.multi_get_keys + direct.resources.reads.point_gets <= 8,
        "{:?}",
        direct.resources.reads
    );
    // A window counts the nodes found, not the IDs listed: the deleted and
    // missing IDs come first and are skipped.
    for (text, parameters, expected) in [
        (
            "MATCH (n:Item) WHERE id(n) IN $ids RETURN n.k AS k LIMIT 1",
            json!({"ids": [deleted, missing, item]}),
            vec![vec![json!(7)]],
        ),
        (
            "MATCH (n) WHERE id(n) IN $ids RETURN n.k AS k LIMIT 1",
            json!({"ids": [deleted, missing, other]}),
            vec![vec![json!(7)]],
        ),
        (
            "MATCH (n) WHERE id(n) IN $ids WITH n LIMIT 2 RETURN count(n) AS c",
            json!({"ids": [deleted, missing, item, other]}),
            vec![vec![json!(2)]],
        ),
        (
            "MATCH (n:Item) WHERE id(n) IN $ids RETURN n.k AS k SKIP 1",
            json!({"ids": [deleted, missing, item]}),
            Vec::new(),
        ),
    ] {
        let response = db
            .cypher(request(text, parameters.clone()))
            .await
            .unwrap_or_else(|error| panic!("{text}: {error}"));
        assert_eq!(response.rows, expected, "{text} {parameters}");
    }
    db.close().await.unwrap();
}

/// Storage reads of one request, as `(keys read by point, rows scanned)`.
fn reads(response: &cypher::Response) -> (usize, usize) {
    let reads = response.resources.reads;
    (reads.point_gets + reads.multi_get_keys, reads.scan_rows)
}

/// `id(n) IN $ids`, labelled or not, reads only the listed nodes: the reads
/// of each request are the same in a graph of 40 nodes and one of 4,000.
/// Each result equals the same query written so that it scans: repeats,
/// negative and missing IDs, null, an empty list, nodes of another label,
/// literal lists and lists of parameters included.
#[tokio::test]
async fn id_membership_reads_do_not_grow_with_the_graph() {
    let mut per_size = Vec::new();
    for size in [20, 2_000] {
        let db = database().await;
        run(
            &db,
            &format!(
                "UNWIND range(0, {size}) AS i CREATE (:Item {{k: i}})-[:R]->(:Other {{k: i}})"
            ),
        )
        .await;
        let ids = |label: &str| {
            let db = &db;
            let text = format!("MATCH (n:{label}) WHERE n.k < 3 RETURN id(n) AS id ORDER BY id");
            async move {
                run(db, &text)
                    .await
                    .rows
                    .iter()
                    .map(|row| row[0].as_i64().unwrap())
                    .collect::<Vec<_>>()
            }
        };
        let items = ids("Item").await;
        let others = ids("Other").await;
        let listed = json!([items[0], items[1], items[1], others[0], -5, 9_000_000, items[2]]);
        let literal = format!(
            "MATCH (n:Item) WHERE id(n) IN [{}, {}, {}] RETURN n.k AS k ORDER BY k",
            items[0], others[0], items[2]
        );
        let mut size_reads = Vec::new();
        for (text, parameters) in [
            (
                "MATCH (n) WHERE id(n) IN $ids RETURN n.k AS k ORDER BY k",
                json!({"ids": listed}),
            ),
            (
                "MATCH (n:Item) WHERE id(n) IN $ids RETURN n.k AS k ORDER BY k",
                json!({"ids": listed}),
            ),
            (
                "MATCH (n:Other) WHERE id(n) IN $ids RETURN n.k AS k ORDER BY k",
                json!({"ids": listed}),
            ),
            (
                "MATCH (n) WHERE id(n) IN $ids RETURN count(n) AS c",
                json!({"ids": listed}),
            ),
            (
                "MATCH (n) WHERE id(n) IN $ids RETURN n.k AS k",
                json!({"ids": []}),
            ),
            (
                "MATCH (n) WHERE id(n) IN $ids RETURN n.k AS k",
                json!({"ids": null}),
            ),
            (
                "MATCH (n:Item) WHERE id(n) IN $ids RETURN n.k AS k",
                json!({"ids": [-1, null]}),
            ),
            (
                "MATCH (n) WHERE id(n) IN [$a, $b, 9000000] RETURN n.k AS k ORDER BY k",
                json!({"a": items[0], "b": others[1]}),
            ),
            (literal.as_str(), json!({})),
            (
                "MATCH (n) WHERE id(n) = $id RETURN n.k AS k",
                json!({"id": others[2]}),
            ),
            (
                "MATCH (n:Item)-[:R]->(m) WHERE id(n) IN $ids RETURN m.k AS k ORDER BY k",
                json!({"ids": listed}),
            ),
        ] {
            let direct = db
                .cypher(request(text, parameters.clone()))
                .await
                .unwrap_or_else(|error| panic!("{text}: {error}"));
            let scanned = db
                .cypher(request(
                    &text.replace("id(n)", "(id(n) + 0)"),
                    parameters.clone(),
                ))
                .await
                .unwrap();
            assert_eq!(direct.rows, scanned.rows, "{text} {parameters}");
            let (keys, scanned_rows) = reads(&direct);
            assert_eq!(scanned_rows, 0, "{text} {parameters}");
            // Each listed node, its properties and an expansion's edges and
            // targets: a few reads per listed ID.
            assert!(keys <= 40, "{text} {parameters}: {keys}");
            size_reads.push(reads(&direct));
        }
        per_size.push(size_reads);
        db.close().await.unwrap();
    }
    assert_eq!(per_size[0], per_size[1]);
}

/// A list of up to one record batch, or any list the statement writes,
/// reads by point reads, never the label or the graph: every listed ID once.
/// A wider list parameter reads the label (or the graph) instead of every
/// listed ID, with the same result, unless a narrower ID test beside it
/// drives the point reads.
#[tokio::test]
async fn id_lists_point_read_up_to_one_record_batch_or_when_written() {
    let served = helix_planner::ir::ElementIds::MAX_FILTER_POINT_READS;
    let db = database().await;
    run(
        &db,
        "UNWIND range(0, 2999) AS i CREATE (:Item {k: i}), (:Other {k: i})",
    )
    .await;
    run(&db, "UNWIND range(0, 49) AS i CREATE (:Tag {k: i})").await;
    let ids = |text: &'static str| {
        let db = &db;
        async move {
            run(db, text)
                .await
                .rows
                .iter()
                .map(|row| row[0].clone())
                .collect::<Vec<_>>()
        }
    };
    let items = ids("MATCH (n:Item) WHERE n.k % 2 = 0 RETURN id(n) AS id").await;
    let tags = ids("MATCH (n:Tag) RETURN id(n) AS id").await;
    assert_eq!((items.len(), tags.len()), (1_500, 50));
    let listed = &items[..served];
    for text in [
        "MATCH (n) WHERE id(n) IN $ids RETURN count(n.k) AS c",
        "MATCH (n:Item) WHERE id(n) IN $ids RETURN count(n.k) AS c",
        "MATCH (n:Other) WHERE id(n) IN $ids RETURN count(n.k) AS c",
    ] {
        let response = db
            .cypher(request(text, json!({"ids": listed})))
            .await
            .unwrap();
        let expected = if text.contains(":Other") { 0 } else { served };
        assert_eq!(response.rows, vec![vec![json!(expected)]], "{text}");
        let (keys, scanned_rows) = reads(&response);
        assert_eq!(scanned_rows, 0, "{text}");
        // A few keys per listed node (its row, its label check and its
        // properties): never the other 5,744 nodes.
        assert!(keys <= 3 * served + 8, "{text}: {keys}");
    }

    // All 1,500 items written in the statement: more IDs than one batch, and
    // more than a scan of an unknown label is estimated to read.
    let written = items
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    for (text, expected) in [
        (
            format!("MATCH (n) WHERE id(n) IN [{written}] RETURN count(n.k) AS c"),
            1_500,
        ),
        (
            format!("MATCH (n:Item) WHERE id(n) IN [{written}] RETURN count(n.k) AS c"),
            1_500,
        ),
        (
            format!("MATCH (n:Other) WHERE id(n) IN [{written}] RETURN count(n.k) AS c"),
            0,
        ),
    ] {
        let response = db.cypher(request(&text, json!({}))).await.unwrap();
        assert_eq!(response.rows, vec![vec![json!(expected)]], "{text}");
        let (keys, scanned_rows) = reads(&response);
        assert_eq!(scanned_rows, 0, "{text}");
        assert!(keys <= 3 * 1_500 + 8, "{text}: {keys}");
    }

    // Every item and every tag: far more IDs than tags.
    let wide = items.iter().chain(&tags).cloned().collect::<Vec<_>>();
    let text = "MATCH (n:Tag) WHERE id(n) IN $ids RETURN count(n.k) AS c";
    let response = db
        .cypher(request(text, json!({"ids": wide})))
        .await
        .unwrap();
    assert_eq!(response.rows, vec![vec![json!(50)]]);
    let scanned = db
        .cypher(request(
            &text.replace("id(n)", "(id(n) + 0)"),
            json!({"ids": wide}),
        ))
        .await
        .unwrap();
    assert_eq!(response.rows, scanned.rows);
    // The 50 tags and their properties, not the 1,550 listed IDs.
    let (keys, _) = reads(&response);
    assert!(keys <= 3 * 50 + 8, "{keys}");

    // Beside that wide list, a narrower ID test reads only the IDs both
    // admit, in either order, never the label or the graph.
    let missing = 10_000_000;
    for (text, parameters, expected) in [
        (
            "MATCH (n:Item) WHERE id(n) IN $ids AND id(n) = $id RETURN count(n.k) AS c",
            json!({"ids": wide, "id": items[3]}),
            1,
        ),
        (
            "MATCH (n:Item) WHERE id(n) = $id AND id(n) IN $ids RETURN count(n.k) AS c",
            json!({"ids": wide, "id": items[3]}),
            1,
        ),
        (
            "MATCH (n) WHERE id(n) IN $ids AND id(n) IN $few RETURN count(n.k) AS c",
            json!({"ids": wide, "few": [items[0], items[1], tags[0], missing]}),
            3,
        ),
        (
            "MATCH (n:Tag) WHERE id(n) IN $ids AND id(n) IN $few RETURN count(n.k) AS c",
            json!({"ids": wide, "few": [items[0], items[1], tags[0], missing]}),
            1,
        ),
        // No ID passes both tests, so nothing is read.
        (
            "MATCH (n) WHERE id(n) IN $ids AND id(n) = $id RETURN count(n.k) AS c",
            json!({"ids": wide, "id": missing}),
            0,
        ),
    ] {
        let response = db
            .cypher(request(text, parameters.clone()))
            .await
            .unwrap_or_else(|error| panic!("{text}: {error}"));
        assert_eq!(response.rows, vec![vec![json!(expected)]], "{text}");
        let scanned = db
            .cypher(request(
                &text.replace("id(n)", "(id(n) + 0)"),
                parameters.clone(),
            ))
            .await
            .unwrap();
        assert_eq!(response.rows, scanned.rows, "{text}");
        let (keys, scanned_rows) = reads(&response);
        assert_eq!(scanned_rows, 0, "{text}");
        assert!(keys <= 3 * 4 + 8, "{text}: {keys}");
    }
    db.close().await.unwrap();
}
