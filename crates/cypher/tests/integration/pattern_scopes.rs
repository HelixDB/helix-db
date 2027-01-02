use crate::allocations;
use helix_planner::relational as r;

#[test]
fn bound_match_resolution_does_not_copy_unrelated_visible_names() {
    let mut expected = [None; 3];
    for width in [1, 16, 128, 512] {
        let patterns = (0..width)
            .map(|slot| format!("(n{slot})"))
            .collect::<Vec<_>>()
            .join(",");
        let baseline = helix_cypher::parse(&format!("MATCH {patterns} RETURN n0")).unwrap();
        for (index, repetitions) in [1, 16, 128].into_iter().enumerate() {
            let syntax = helix_cypher::parse(&format!(
                "MATCH {patterns} {}RETURN n0",
                "MATCH (n0) ".repeat(repetitions)
            ))
            .unwrap();
            let (before, baseline_allocations) =
                allocations::observe(|| helix_cypher::resolve(&baseline));
            let before = before.unwrap();
            let (after, measured) = allocations::observe(|| helix_cypher::resolve(&syntax));
            let after = after.unwrap();
            let extra = (
                measured.allocations - baseline_allocations.allocations,
                measured.bytes - baseline_allocations.bytes,
            );
            let expected = expected[index].get_or_insert(extra);
            assert_eq!(extra, *expected, "width={width}, repetitions={repetitions}");
            assert_eq!(before.bindings(), after.bindings());
            assert_eq!(before.returns(), after.returns());
            assert_eq!(after.operators().len(), 2 + repetitions);
        }
    }
}

#[test]
fn create_distinguishes_incoming_bindings_from_new_and_shadowed_names() {
    for source in [
        "CREATE (a:N),(b:N),(a)-[:R]->(b)",
        "CREATE (a:N) WITH a AS b CREATE (b)-[:R]->(:N) RETURN b",
        "CREATE (a:N) WITH 1 AS x CREATE (a:N) RETURN x,a",
        "MATCH (a:N) CREATE (a)-[:R]->(:N) RETURN a",
        "MATCH () WITH 1 AS x CREATE (`@0`:N) RETURN `@0`",
    ] {
        helix_cypher::compile(source).unwrap_or_else(|error| panic!("{source}: {error}"));
    }
    for source in [
        "MATCH (a:N) CREATE (a:N)",
        "CREATE (a:N),(a:N)",
        "CREATE (a:N),(a)",
        "MATCH ()-[r:R]->() CREATE (:N)-[r:R]->(:N)",
        "CREATE (a:N)-[r:R]->(b:N),(a)-[r:R]->(b)",
        "MATCH (a:N) WITH a AS b CREATE (b {x:1})-[:R]->(:N)",
    ] {
        let error = helix_cypher::compile(source).expect_err(source);
        assert_eq!(error.phase, r::ErrorPhase::Compile, "{source}");
        assert_eq!(error.category, "syntax_error", "{source}");
        assert_eq!(error.detail, "variable_already_bound", "{source}");
    }
}

#[test]
fn create_properties_can_only_read_entities_already_in_the_row() {
    for source in [
        "MATCH (a:N) CREATE (a)-[:R {x:a.x}]->(:N {x:a.x})",
        "WITH 1 AS x CREATE (:N {x:x})",
        "CREATE (a:N {x:1}), (b:N {x:a.x}), (a)-[r:R {x:b.x}]->(b)-[:S {x:r.x}]->(a)",
        "CREATE (:N)-[r:R {x:c.x}]->(:N), (c:N {x:17}) RETURN r.x",
        "MATCH (a:N), (b:N {x:a.x}) RETURN b",
    ] {
        helix_cypher::compile(source).unwrap_or_else(|error| panic!("{source}: {error}"));
    }
    for source in [
        "CREATE (a:N {x:id(a)})",
        "CREATE (:N {x:b.x}), (b:N {x:1})",
        "CREATE (:N {x:type(r)})-[r:R]->(:N)",
        "CREATE p=(:N {x:length(p)})-[:R]->(:N)",
        "CREATE (:N)-[:R {x:s.x}]->(:N)-[s:S {x:1}]->(:N)",
        "CREATE (:N)-[r:R {x:type(r)}]->(:N)",
        "CREATE (:N)-[r:R]->(:N), (:N {x:r.x})",
        "CREATE p=(:N)-[:R]->(:N), (:N)-[:S {x:length(p)}]->(:N)",
    ] {
        let error = helix_cypher::compile(source).expect_err(source);
        assert_eq!(error.phase, r::ErrorPhase::Compile, "{source}");
        assert_eq!(error.category, "syntax_error", "{source}");
        assert_eq!(error.detail, "undefined_variable", "{source}");
    }
}
