use super::*;
use crate::model::Endpoint;

fn json(request: &QueryRequest) -> serde_json::Value {
    serde_json::to_value(request).unwrap()
}

fn fence() -> Fence {
    Fence {
        state_key: "neo4j".into(),
        owner: "me".into(),
    }
}

/// Entries every fenced batch starts with.
const GATE: usize = 2;

fn node() -> NodeRecord {
    NodeRecord {
        element_id: "4:db:1".into(),
        labels: vec!["Doc".into()],
        properties: Properties::from([(
            "embedding".to_string(),
            PropertyValue::F32Array(vec![0.5, -0.25]),
        )]),
    }
}

#[test]
fn node_creates_carry_typed_literals() {
    let policy = LabelPolicy::new(vec![], "Node".into());
    let body = json(&create_nodes(&fence(), &policy, &[node()]));
    let add = &body["query"]["write"]["entries"][GATE]["query"]["root"];
    let text = add.to_string();
    assert!(text.contains("\"f32_array\":[0.5,-0.25]"), "{text}");
    assert!(text.contains("\"_neo4j_id\""), "{text}");
    assert!(text.contains("\"Doc\""), "{text}");
}

fn rel(id: &str, rel_type: &str, props: Vec<(&str, PropertyValue)>) -> RelRecord {
    RelRecord {
        element_id: id.into(),
        rel_type: rel_type.into(),
        start: Endpoint {
            element_id: "4:db:1".into(),
            labels: vec!["P".into()],
        },
        end: Endpoint {
            element_id: "4:db:2".into(),
            labels: vec!["P".into()],
        },
        properties: props.into_iter().map(|(k, v)| (k.to_string(), v)).collect(),
    }
}

#[test]
fn scalar_edges_group_by_type_and_signature() {
    let rels = [
        rel("r1", "KNOWS", vec![("since", PropertyValue::I64(1))]),
        rel("r2", "KNOWS", vec![("since", PropertyValue::I64(2))]),
        // Same key, other type: its own group.
        rel(
            "r3",
            "KNOWS",
            vec![("since", PropertyValue::String("x".into()))],
        ),
        rel(
            "r4",
            "CITES",
            vec![("at", PropertyValue::DateTime(86_400_000))],
        ),
        rel(
            "r5",
            "CITES",
            vec![("at", PropertyValue::DateTime(86_400_000))],
        ),
        // The last and first instants RFC 3339 text holds, and the largest
        // f32 below the max.
        rel(
            "r6",
            "SPAN",
            vec![("at", PropertyValue::DateTime(253_402_300_799_999))],
        ),
        rel(
            "r7",
            "SPAN",
            vec![("at", PropertyValue::DateTime(-62_167_219_200_000))],
        ),
        rel(
            "r8",
            "F32",
            vec![("f", PropertyValue::F32(f32::MAX.next_down()))],
        ),
    ];
    let edges: Vec<_> = rels
        .iter()
        .enumerate()
        .map(|(i, r)| (r, i as u64, 9))
        .collect();
    let body = json(&create_edges(&fence(), &edges, false));
    let entries = &body["query"]["write"]["entries"].as_array().unwrap()[GATE..];
    assert_eq!(entries.len(), 5, "{body}");
    assert!(
        entries.iter().all(|e| e.get("for_each").is_some()),
        "{body}"
    );
    let g0 = body["parameters"]["g0"].as_array().unwrap();
    assert_eq!(g0.len(), 2);
    assert_eq!(g0[1]["f"], 1);
    assert_eq!(g0[1]["t"], 9);
    // Keys are sorted: `_neo4j_id` before `since`.
    assert_eq!(g0[1]["p0"], "r2");
    assert_eq!(g0[1]["p1"], 2);
    assert_eq!(
        body["parameters"]["g2"][0]["p1"],
        "1970-01-02T00:00:00.000Z"
    );
    let types = body["parameter_types"].to_string();
    assert!(types.contains("date_time"), "{types}");
    let add = entries[0]["for_each"]["body"][0].to_string();
    assert!(
        add.contains("\"KNOWS\"") && add.contains("\"since\""),
        "{add}"
    );
}

#[test]
fn non_scalar_and_guarded_edges_stay_literal() {
    let rels = [
        rel(
            "r1",
            "KNOWS",
            vec![("v", PropertyValue::F32Array(vec![0.5]))],
        ),
        rel("r2", "KNOWS", vec![("w", PropertyValue::F64(f64::NAN))]),
        rel("r3", "KNOWS", vec![("n", PropertyValue::Null)]),
        rel("r4", "KNOWS", vec![("b", PropertyValue::Bytes(vec![1]))]),
        rel(
            "r5",
            "KNOWS",
            vec![("d", PropertyValue::DateTime(i64::MAX))],
        ),
        rel(
            "r6",
            "KNOWS",
            vec![("s", PropertyValue::StringArray(vec![]))],
        ),
        // Years 10000 and -1: their RFC 3339 text does not parse back.
        rel(
            "r8",
            "KNOWS",
            vec![("d", PropertyValue::DateTime(253_402_300_800_000))],
        ),
        rel(
            "r9",
            "KNOWS",
            vec![("d", PropertyValue::DateTime(-62_198_755_200_000))],
        ),
        // Their shortest JSON reads back outside the f32 range.
        rel("r10", "KNOWS", vec![("f", PropertyValue::F32(f32::MAX))]),
        rel("r11", "KNOWS", vec![("f", PropertyValue::F32(f32::MIN))]),
    ];
    let edges: Vec<_> = rels.iter().map(|r| (r, 1, 2)).collect();
    let body = json(&create_edges(&fence(), &edges, false));
    let entries = &body["query"]["write"]["entries"].as_array().unwrap()[GATE..];
    assert_eq!(entries.len(), rels.len());
    assert!(entries.iter().all(|e| e.get("query").is_some()), "{body}");
    assert!(body.get("parameters").is_none());
    assert!(body.to_string().contains("\"f32_array\":[0.5]"));

    let scalar = rel("r7", "KNOWS", vec![("since", PropertyValue::I64(1))]);
    let body = json(&create_edges(&fence(), &[(&scalar, 1, 2)], true));
    let entries = &body["query"]["write"]["entries"].as_array().unwrap()[GATE..];
    // lookup, then the create guarded on it
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[1]["query"]["condition"]["var_empty"], "e0");
}

#[test]
fn replay_ends_with_the_cursor_update() {
    let steps = vec![Step::DropNode {
        label: "Doc".into(),
        element_id: "4:db:1".into(),
    }];
    let body = json(&replay(&fence(), &steps, Some("CURSOR")));
    let entries = body["query"]["write"]["entries"].as_array().unwrap();
    // fence, lookup, guarded drop, state lookup, cursor write
    assert_eq!(entries.len(), GATE + 4);
    assert!(entries[GATE + 3].to_string().contains("CURSOR"));
    assert_eq!(body["query"]["write"]["returns"][0], "cursor");
}

#[test]
fn rel_upserts_guard_every_create_on_its_endpoints() {
    let rel = RelRecord {
        element_id: "5:db:9".into(),
        rel_type: "KNOWS".into(),
        start: Endpoint {
            element_id: "4:db:1".into(),
            labels: vec!["P".into()],
        },
        end: Endpoint {
            element_id: "4:db:2".into(),
            labels: vec!["P".into()],
        },
        properties: Properties::new(),
    };
    let steps = vec![Step::UpsertRel {
        rel_type: rel.rel_type.clone(),
        element_id: rel.element_id.clone(),
        start: ("P".into(), "4:db:1".into()),
        end: ("P".into(), "4:db:2".into()),
        create: edge_properties(&rel),
        set: Properties::from([("w".to_string(), PropertyValue::I64(1))]),
        remove: vec!["old".into()],
    }];
    let body = json(&replay(&fence(), &steps, Some("C")));
    let entries = body["query"]["write"]["entries"].as_array().unwrap();
    let conditions: Vec<_> = entries[GATE..]
        .iter()
        .map(|e| e["query"]["condition"].clone())
        .collect();
    assert_eq!(conditions[0], serde_json::Value::Null);
    assert_eq!(conditions[1]["var_empty"], "v1");
    assert_eq!(conditions[2]["var_not_empty"], "v2");
    assert_eq!(conditions[3]["var_not_empty"], "v3");
    assert_eq!(conditions[4]["var_not_empty"], "v1");
}

#[test]
fn upserts_without_changes_skip_the_update_entry() {
    let steps = vec![Step::UpsertNode {
        label: "Doc".into(),
        element_id: "4:db:1".into(),
        create: Properties::new(),
        set: Properties::new(),
        remove: vec![],
    }];
    let body = json(&replay(&fence(), &steps, Some("C")));
    // fence, lookup, guarded create, state lookup, cursor write
    assert_eq!(
        body["query"]["write"]["entries"].as_array().unwrap().len(),
        GATE + 4
    );
}

#[test]
fn remove_only_updates_are_supported() {
    let steps = vec![Step::UpsertNode {
        label: "Doc".into(),
        element_id: "4:db:1".into(),
        create: Properties::new(),
        set: Properties::new(),
        remove: vec!["a".into(), "b".into()],
    }];
    let text = json(&replay(&fence(), &steps, Some("C"))).to_string();
    assert_eq!(text.matches("remove_property").count(), 2, "{text}");
}

#[test]
fn every_data_write_starts_with_the_fence() {
    let policy = LabelPolicy::new(vec![], "Node".into());
    let fence = fence();
    let requests = [
        create_nodes(&fence, &policy, &[node()]),
        create_edges(&fence, &[], true),
        replay(&fence, &[], Some("C")),
        replay(&fence, &[], None),
        reject(&fence, "C", "[]", "e"),
        write_state(&fence, "{}", None),
    ];
    let gate = fence_entries(&fence).map(|e| serde_json::to_value(e).unwrap());
    for request in &requests {
        let body = json(request);
        let entries = body["query"]["write"]["entries"].as_array().unwrap();
        assert_eq!(&entries[..GATE], &gate, "{body}");
    }
}

#[test]
fn the_fence_reads_this_owner_and_fails_only_when_absent() {
    let [lookup, refuse] = fence_entries(&fence()).map(|e| serde_json::to_value(e).unwrap());
    let text = lookup.to_string();
    assert!(
        text.contains(LEASE_LABEL) && text.contains("\"me\""),
        "{text}"
    );
    assert_eq!(lookup["query"]["name"], "fence");
    assert_eq!(refuse["query"]["condition"]["var_empty"], "fence");
    let text = refuse.to_string();
    assert!(text.contains(FENCE_LABEL), "{text}");
}

#[test]
fn lease_takes_compare_the_heartbeat_they_saw() {
    let seen = Seen::Heartbeat {
        owner: Some("old".into()),
        heartbeat_ms: Some(42),
    };
    let text = json(&take_lease("neo4j", "me", 7, &seen)).to_string();
    assert!(text.contains("\"old\"") && text.contains("42"), "{text}");
    let released = Seen::Heartbeat {
        owner: None,
        heartbeat_ms: None,
    };
    let text = json(&take_lease("neo4j", "me", 7, &released)).to_string();
    assert_eq!(text.matches("is_null").count(), 2, "{text}");
    let body = json(&take_lease("neo4j", "me", 7, &Seen::Nothing));
    assert_eq!(body["query"]["write"]["returns"][0], "held");
}
