import assert from "node:assert/strict";
import {
  BatchCondition,
  BindingProjection,
  DateTime,
  EdgeRef,
  GrepPattern,
  HybridTextArm,
  HybridVectorArm,
  QueryError,
  QueryValue,
  Expr,
  GraphSelection,
  IndexSpec,
  NodeRef,
  Predicate,
  PropertyInput,
  PropertyProjection,
  PropertyValue,
  QueryParamType,
  QueryRequest,
  SearchConsistency,
  RepeatConfig,
  ShortestPathDirection,
  SourcePredicate,
  StreamBound,
  Traversal,
  VectorDistanceMetric,
  WhenThen,
  bytes,
  defineParams,
  g,
  i64,
  param,
  parseIndexDdlReceipt,
  parseIndexOperationStatus,
  readBatch,
  stringifyJson,
  structuralJsonEqual,
  parseJson,
  sub,
  writeBatch,
} from "../src/index.js";

function parsed(value: unknown) {
  return JSON.parse(stringifyJson(value));
}

const operationId = "018f0c58-6bc7-7c56-8d3d-9c5f18a0f001";
assert.equal(
  parseIndexDdlReceipt({ kind: "accepted", operation_id: operationId, index_id: "42", generation: "3", future: true }).kind,
  "accepted",
);
const parsedOperationStatus = parseIndexOperationStatus({
  status: "blocked",
  operation_id: operationId,
  index_id: "42",
  generation: "3",
  operation_kind: "build",
  family: "secondary",
  stage: "scan",
  attempt: 2,
  progress: { entities: "9", input_bytes: "10", output_operations: "11", output_bytes: "12", future: true },
  blocker_code: "uniqueness_violation",
  future: true,
});
assert.equal(parsedOperationStatus.status, "blocked");
// What a server reports of an in-memory vector build, in fields this SDK does not model.
assert.equal(
  parseIndexOperationStatus({
    status: "running",
    operation_id: operationId,
    index_id: "42",
    generation: "3",
    operation_kind: "build",
    family: "vector",
    stage: "scan",
    attempt: 0,
    progress: { entities: "0", input_bytes: "0", output_operations: "0", output_bytes: "0" },
    vector_build_path: { path: "bulk" },
    vector_bulk_build: { bulk_attempt: 2, bulk_attempt_limit: 3, phase: "waiting", waiting_for: "memory" },
  }).status,
  "running",
);
for (const [family, stage] of [
  ["vector", "validate_legacy_physical"],
  ["text", "validate_manifests"],
  ["substring", "scan_partitions"],
] as const) {
  const status = parseIndexOperationStatus({
    status: "queued",
    operation_id: operationId,
    index_id: "42",
    generation: "3",
    operation_kind: "build",
    family,
    stage,
    attempt: 0,
    progress: { entities: "0", input_bytes: "0", output_operations: "0", output_bytes: "0" },
  });
  assert.equal(status.stage, stage);
}
assert.throws(
  () =>
    parseIndexOperationStatus({
      status: "queued",
      operation_id: operationId,
      index_id: "42",
      generation: "3",
      operation_kind: "build",
      family: "text",
      stage: "await_upload",
      attempt: 0,
      progress: { entities: "0", input_bytes: "0", output_operations: "0", output_bytes: "0" },
    }),
  TypeError,
);
assert.throws(() => parseIndexDdlReceipt({ kind: "future" }), TypeError);
assert.throws(
  () =>
    parseIndexOperationStatus({
      ...parsedOperationStatus,
      operation_id: operationId.toUpperCase(),
    }),
  TypeError,
);

assert.equal(structuralJsonEqual('{"n":9223372036854775807}', '{"n":9223372036854775807}'), true);
assert.equal(structuralJsonEqual('{"n":9223372036854775807}', '{"n":9223372036854775806}'), false);
assert.deepEqual(parseJson('{"n":9223372036854775807,"nested":[-9223372036854775808]}'), {
  n: 9223372036854775807n,
  nested: [-9223372036854775808n],
});

assert.deepEqual(parsed(PropertyValue.null()), "null");
assert.deepEqual(parsed(PropertyValue.bytes(new Uint8Array([0, 255]))), { bytes: [0, 255] });
assert.deepEqual(parsed(PropertyValue.from(bytes([0, 255]))), { bytes: [0, 255] });
for (const value of [-1, 1.5, 256, "7", true]) {
  assert.throws(() => PropertyValue.bytes([value] as never), /byte at index 0 must be an integer from 0 to 255/);
  assert.throws(() => PropertyValue.from(bytes([value] as never)), /byte at index 0 must be an integer from 0 to 255/);
}
assert.deepEqual(parsed(PropertyInput.param("limit")), { expr: { param: "limit" } });
assert.deepEqual(parsed(NodeRef.param("node_ids")), { param: "node_ids" });
assert.deepEqual(parsed(StreamBound.literal(0)), { literal: 0 });
assert.deepEqual(parsed(StreamBound.literal(BigInt(Number.MAX_SAFE_INTEGER))), {
  literal: Number.MAX_SAFE_INTEGER,
});
for (const value of [-1, -1n, -9_007_199_254_740_993n]) {
  assert.throws(() => StreamBound.literal(value), TypeError);
}
assert.throws(() => StreamBound.literal(BigInt(Number.MAX_SAFE_INTEGER) + 1n), TypeError);
assert.deepEqual(parsed(QueryParamType.array(QueryParamType.array(QueryParamType.f64()))), { array: { array: "f64" } });
assert.equal(Object.isFrozen(param.array(param.string())), true);
assert.equal(Object.isFrozen(QueryParamType.array(QueryParamType.string())), true);
assert.equal(Object.isFrozen(readBatch()), true);
assert.equal(Object.isFrozen(writeBatch()), true);
assert.equal(PropertyValue.string("x").asStr(), "x");
assert.equal(PropertyValue.i64(1n).asI64(), 1n);
assert.equal(DateTime.parseRfc3339("1969-12-31T23:59:59.999-00:00").toRfc3339(), "1969-12-31T23:59:59.999Z");
assert.equal(DateTime.parseRfc3339("2026-04-05t12:34:56z").toRfc3339(), "2026-04-05T12:34:56.000Z");
for (const value of ["2026-04-05", "2026-04-05T12:34:56", "2026-02-30T12:00:00Z", "2026-01-01T24:00:00Z"]) {
  assert.throws(() => DateTime.parseRfc3339(value), TypeError);
}
assert.equal(DateTime.fromMillis(8_640_000_000_000_000n).toRfc3339(), "+275760-09-13T00:00:00.000Z");
for (const millis of [8_640_000_000_000_001n, -8_640_000_000_000_001n]) {
  assert.throws(
    () => DateTime.fromMillis(millis).toRfc3339(),
    (error: unknown) => {
      assert.ok(error instanceof QueryError);
      assert.equal(error.kind, "InvalidDateTimeParameter");
      assert.equal(error.path, "datetime");
      assert.equal(error.millis, millis);
      return true;
    },
  );
}

assert.deepEqual(parsed(Expr.prop("a").add(Expr.val(1)).neg()), {
  neg: { expr: { add: { left: { property: "a" }, right: { constant: { i64: 1 } } } } },
});

assert.deepEqual(parsed(Predicate.eq("username", Expr.param("name"))), {
  eq: { left: { property: "username" }, right: { param: "name" } },
});
assert.deepEqual(parsed(Predicate.between("age", Expr.param("min_age"), 65)), {
  between: { value: { property: "age" }, min: { param: "min_age" }, max: { constant: { i64: 65 } } },
});
assert.deepEqual(parsed(SourcePredicate.or([SourcePredicate.hasKey("name"), SourcePredicate.startsWith("name", "A")])), {
  or: {
    predicates: [
      { has_key: { property: "name" } },
      { starts_with: { value: { property: "name" }, prefix: { constant: { string: "A" } } } },
    ],
  },
});

const rowBindingTraversal = g()
  .nWithLabel("Service")
  .bind("service")
  .optional(sub().in("CREATES").bind("deployment"))
  .union([sub().in("MANAGES").bind("owner"), sub().out("ROUTES_TO").bind("workload")])
  .projectDistinctBindings([
    BindingProjection.binding("service", "$id", "service_id"),
    BindingProjection.current("$id", "current_id"),
    BindingProjection.coalesce(
      [
        BindingProjection.bindingRef("deployment", "$id"),
        BindingProjection.bindingRef("owner", "$id"),
        BindingProjection.bindingRef("workload", "$id"),
      ],
      "workload_id",
    ),
  ]);
const rowBindingJson = parsed(rowBindingTraversal);
assert.equal(rowBindingTraversal.hasTerminal(), true);
assert.equal(rowBindingJson.root.project_bindings.distinct, true);
assert.deepEqual(rowBindingJson.root.project_bindings.projections[0], {
  property: { target: { binding: "service" }, source: "$id", alias: "service_id" },
});

const read = readBatch()
  .varAs("user", g().nWhere(SourcePredicate.eq("username", "alice")))
  .varAs("friends", g().n(NodeRef.var("user")).out("FOLLOWS").dedup().limit(100))
  .returning(["user", "friends"]);
assert.deepEqual(parsed(read), {
  entries: [
    {
      query: {
        name: "user",
        root: {
          nodes_where: { predicate: { eq: { left: { property: "username" }, right: { constant: { string: "alice" } } } } },
        },
      },
    },
    {
      query: {
        name: "friends",
        root: {
          limit: {
            input: {
              dedup: {
                input: {
                  out: {
                    input: { nodes: { reference: { var: "user" } } },
                    label: "FOLLOWS",
                  },
                },
              },
            },
            count: { literal: 100 },
          },
        },
      },
    },
  ],
  returns: ["user", "friends"],
});

const write = writeBatch()
  .varAs("alice", g().addN("User", { name: "Alice", tier: "pro" }))
  .varAs("bob", g().addN("User", [["name", "Bob"]]))
  .varAs("linked", g().n(NodeRef.var("alice")).addE("FOLLOWS", NodeRef.var("bob"), { since: "2026-01-01" }).count())
  .returning(["alice", "bob", "linked"]);
const writeJson = parsed(write);
assert.equal(writeJson.entries[0].query.root.add_n.label, "User");
assert.deepEqual(writeJson.entries[0].query.root.add_n.properties[0], ["name", { value: { string: "Alice" } }]);

const conditional = readBatch()
  .varAs("user", g().nWithLabel("User"))
  .varAsIf("posts", BatchCondition.varNotEmpty("user"), g().n(NodeRef.var("user")).out("POSTED"));
assert.deepEqual(parsed(conditional).entries[1].query.condition, { var_not_empty: "user" });

const shortestPath = readBatch()
  .varAs(
    "path",
    g().shortestPath(NodeRef.id(1n), NodeRef.param("target"), 5, {
      label: "FOLLOWS",
      direction: ShortestPathDirection.Both,
    }),
  )
  .returning(["path"]);
assert.deepEqual(parsed(shortestPath).entries[0].query.root, {
  shortest_path: {
    source: { ids: [1] },
    target: { param: "target" },
    label: "FOLLOWS",
    direction: "both",
    max_depth: 5,
  },
});

const graphSelection = new GraphSelection({
  nodeTraversal: g().nWhere(SourcePredicate.hasKey("$id")),
  edgeTraversal: g().eWhere(SourcePredicate.hasKey("$id")),
  direction: "directed",
  nodeProperties: ["path"],
  edgeProperties: ["line"],
  externalIdentityProperty: "external_id",
  graphifyEdgeKeyProperty: "key",
  weightProperty: "weight",
  maxNodes: 2,
  maxEdges: 3,
  allowFullScan: true,
});
const graphQuery = parsed(graphSelection.toQueryRequest());
assert.deepEqual(graphQuery.query.read.returns, ["nodes", "edges"]);
assert.equal(JSON.stringify(graphQuery).includes("__helix_graph_external_id"), true);
assert.equal(JSON.stringify(graphQuery).includes("__helix_graph_edge_source"), true);
assert.throws(
  () =>
    new GraphSelection({
      nodeTraversal: g().nWhere(SourcePredicate.hasKey("$id")),
      edgeTraversal: g().eWhere(SourcePredicate.hasKey("$id")),
      nodeProperties: ["__helix_graph_collision"],
    }),
  Error,
);
assert.throws(
  () =>
    new GraphSelection({
      nodeTraversal: g().n(NodeRef.all()).hasLabel("File"),
      edgeTraversal: g().e(EdgeRef.all()).hasLabel("DEPENDS_ON"),
    }),
  /allowFullScan/,
);

const vector = readBatch().varAs(
  "hits",
  g()
    .vectorSearchNodes("Doc", "embedding", [1, 0, 0], 5, null)
    .project([PropertyProjection.renamed("$id", "doc_id"), PropertyProjection.renamed("$distance", "score")]),
);
assert.deepEqual(parsed(vector).entries[0].query.root.project.input.vector_search_nodes, {
  label: "Doc",
  property: "embedding",
  query_vector: { value: { f32_array: [1, 0, 0] } },
  k: { literal: 5 },
});

// The `With` forms send a literal vector as the plain forms do: an f32 array,
// whatever its numbers look like. A typed value or a parameter is sent as given.
for (const literal of [
  [1, 0, 0],
  [1.5, 0.5, 0],
]) {
  const nodes = g().nWithLabel("Doc");
  const edges = g().eWithLabel("LINKS_TO");
  for (const [runtime, plain] of [
    [g().vectorSearchNodesWith("Doc", "embedding", literal, 5), g().vectorSearchNodes("Doc", "embedding", literal, 5)],
    [g().vectorSearchEdgesWith("LINKS_TO", "embedding", literal, 5), g().vectorSearchEdges("LINKS_TO", "embedding", literal, 5)],
    [nodes.vectorSearchWith("Doc", "embedding", literal, 5), nodes.vectorSearch("Doc", "embedding", literal, 5)],
    [edges.vectorSearchWith("LINKS_TO", "embedding", literal, 5), edges.vectorSearch("LINKS_TO", "embedding", literal, 5)],
  ]) {
    assert.equal(stringifyJson(runtime.intoAst()), stringifyJson(plain.intoAst()));
    assert.ok(stringifyJson(runtime.intoAst()).includes(`"query_vector":{"value":{"f32_array":[${literal.join(",")}]}}`));
  }
}
for (const [input, sent] of [
  [PropertyValue.f32Array([1, 0]), { value: { f32_array: [1, 0] } }],
  [PropertyInput.param("v"), { expr: { param: "v" } }],
  [Expr.param("v"), { expr: { param: "v" } }],
] as const) {
  assert.deepEqual(
    parsed(g().vectorSearchNodesWith("Doc", "embedding", input, Expr.param("k")).intoAst()).vector_search_nodes.query_vector,
    sent,
  );
}

const restrictedVector = readBatch().varAs("hits", g().nWithLabel("Doc").vectorSearch("Doc", "embedding", [1, 0, 0], 5));
assert.deepEqual(parsed(restrictedVector).entries[0].query.root.vector_search_nodes_within, {
  input: {
    nodes_where: {
      predicate: {
        eq: {
          left: { property: "$label" },
          right: { constant: { string: "Doc" } },
        },
      },
    },
  },
  label: "Doc",
  property: "embedding",
  query_vector: { value: { f32_array: [1, 0, 0] } },
  k: { literal: 5 },
});

const restrictedText = readBatch().varAs("hits", g().nWithLabel("Doc").textSearch("Doc", "body", "graph", 5));
assert.deepEqual(parsed(restrictedText).entries[0].query.root.text_search_nodes_within, {
  input: {
    nodes_where: {
      predicate: {
        eq: {
          left: { property: "$label" },
          right: { constant: { string: "Doc" } },
        },
      },
    },
  },
  label: "Doc",
  property: "body",
  query_text: { value: { string: "graph" } },
  k: { literal: 5 },
});

const restrictedTextEdges = readBatch().varAs(
  "hits",
  g().e(EdgeRef.all()).textSearchWith("MENTIONS", "body", PropertyInput.param("query"), Expr.param("limit"), PropertyInput.param("tenant")),
);
const restrictedTextEdgesRoot = parsed(restrictedTextEdges).entries[0].query.root.text_search_edges_within;
assert.deepEqual(restrictedTextEdgesRoot.query_text, { expr: { param: "query" } });
assert.deepEqual(restrictedTextEdgesRoot.k, { expr: { param: "limit" } });
assert.deepEqual(restrictedTextEdgesRoot.tenant_value, { expr: { param: "tenant" } });
assert.equal("edges" in restrictedTextEdgesRoot.input, true);

const grepNodes = readBatch().varAs(
  "hits",
  g()
    .n(NodeRef.ids([1, 2]))
    .grep("Paragraph", "text", GrepPattern.regex("NCT\\d{8}")),
);
assert.equal(
  stringifyJson(parsed(grepNodes).entries[0].query.root),
  '{"grep_nodes_within":{"input":{"nodes":{"reference":{"ids":[1,2]}}},"label":"Paragraph","property":"text","pattern":{"regex":{"text":{"value":{"string":"NCT\\\\d{8}"}},"case_insensitive":false}}}}',
);
const grepEdges = readBatch().varAs(
  "hits",
  g()
    .e(EdgeRef.ids([7]))
    .grep("CITES", "note", GrepPattern.literalParam("p").caseInsensitive()),
);
const grepEdgesRoot = parsed(grepEdges).entries[0].query.root.grep_edges_within;
assert.deepEqual(grepEdgesRoot.pattern, { literal: { text: { expr: { param: "p" } }, case_insensitive: true } });
assert.equal("edges" in grepEdgesRoot.input, true);
assert.deepEqual(
  parsed(readBatch().varAs("hits", g().nWithLabel("Doc").grep("Doc", "body", GrepPattern.literal("a.b")))).entries[0].query.root
    .grep_nodes_within.pattern,
  {
    literal: { text: { value: { string: "a.b" } }, case_insensitive: false },
  },
);
assert.deepEqual(GrepPattern.regexParam("p").toJSON(), { regex: { text: { expr: { param: "p" } }, case_insensitive: false } });

// Hybrid search always emits `rrf_k` (60 unless set) and nests each arm's own inputs.
const hybridNodes = readBatch().varAs(
  "hits",
  g().hybridSearchNodes("Doc", HybridVectorArm.of("embedding", [1, 0], 50), HybridTextArm.of("body", "graph", 50), 10),
);
assert.equal(
  stringifyJson(parsed(hybridNodes).entries[0].query.root),
  '{"hybrid_search_nodes":{"label":"Doc","vector":{"property":"embedding","query_vector":{"value":{"f32_array":[1,0]}},"k":{"literal":50}},"text":{"property":"body","query_text":{"value":{"string":"graph"}},"k":{"literal":50}},"rrf_k":60,"limit":{"literal":10}}}',
);
// `with` sends a literal vector as an f32 array, whatever its numbers look like.
for (const literal of [
  [1, 0],
  [1.5, 0.5],
]) {
  assert.equal(
    stringifyJson(HybridVectorArm.with("embedding", literal, Expr.param("k"))),
    `{"property":"embedding","query_vector":{"value":{"f32_array":[${literal.join(",")}]}},"k":{"expr":{"param":"k"}}}`,
  );
}
assert.equal(
  stringifyJson(HybridVectorArm.with("embedding", PropertyValue.f32Array([1, 0]), 5)),
  '{"property":"embedding","query_vector":{"value":{"f32_array":[1,0]}},"k":{"literal":5}}',
);
const hybridEdges = g().hybridSearchEdges(
  "MENTIONS",
  HybridVectorArm.with("embedding", PropertyInput.param("query_vector"), Expr.param("k")),
  HybridTextArm.with("body", PropertyInput.param("query_text"), 5n),
  Expr.param("limit"),
  { rrfK: 10, tenantValue: PropertyInput.param("tenant") },
);
assert.equal(hybridEdges.state, "edges");
assert.deepEqual(parsed(hybridEdges.intoAst()), {
  hybrid_search_edges: {
    label: "MENTIONS",
    tenant_value: { expr: { param: "tenant" } },
    vector: { property: "embedding", query_vector: { expr: { param: "query_vector" } }, k: { expr: { param: "k" } } },
    text: { property: "body", query_text: { expr: { param: "query_text" } }, k: { literal: 5 } },
    rrf_k: 10,
    limit: { expr: { param: "limit" } },
  },
});
assert.deepEqual(
  parsed(
    g()
      .hybridSearchNodes("Doc", HybridVectorArm.of("embedding", [1], 1), HybridTextArm.of("body", "x", 1), 1, { tenantValue: "acme" })
      .intoAst(),
  ).hybrid_search_nodes.tenant_value,
  { value: { string: "acme" } },
);
assert.equal(
  "tenant_value" in
    parsed(
      g()
        .hybridSearchNodes("Doc", HybridVectorArm.of("e", [1], 1), HybridTextArm.of("b", "x", 1), 1, { tenantValue: null })
        .intoAst(),
    ).hybrid_search_nodes,
  false,
);
const hybridWithinNodes = parsed(
  g()
    .nWithLabel("Doc")
    .hybridSearch("Doc", HybridVectorArm.of("embedding", [1, 0], 5), HybridTextArm.of("body", "graph", 5), 3, { rrfK: 1 })
    .intoAst(),
).hybrid_search_nodes_within;
assert.deepEqual(Object.keys(hybridWithinNodes), ["input", "label", "vector", "text", "rrf_k", "limit"]);
assert.equal("nodes_where" in hybridWithinNodes.input, true);
assert.equal(hybridWithinNodes.rrf_k, 1);
const hybridWithinEdges = g()
  .e(EdgeRef.all())
  .hybridSearch("MENTIONS", HybridVectorArm.of("embedding", [1, 0], 5), HybridTextArm.of("body", "graph", 5), 3);
assert.equal(hybridWithinEdges.state, "edges");
assert.equal(parsed(hybridWithinEdges.intoAst()).hybrid_search_edges_within.rrf_k, 60);
assert.throws(
  () =>
    (g().n(NodeRef.all()).count() as unknown as Traversal<"nodes", "read">).hybridSearch(
      "Doc",
      HybridVectorArm.of("embedding", [1], 1),
      HybridTextArm.of("body", "x", 1),
      1,
    ),
  /hybridSearch requires a node or edge traversal/,
);
assert.throws(
  () =>
    (g() as unknown as Traversal<"nodes", "read">).hybridSearch(
      "Doc",
      HybridVectorArm.of("embedding", [1], 1),
      HybridTextArm.of("body", "x", 1),
      1,
    ),
  /hybridSearch requires a node or edge traversal/,
);
assert.throws(
  () => (g().n(NodeRef.all()).count() as unknown as Traversal<"nodes", "read">).grep("Doc", "body", GrepPattern.literal("x")),
  /node or edge traversal/,
);
assert.equal(
  stringifyJson(Predicate.matches("text", GrepPattern.literalParam("p").caseInsensitive())),
  '{"matches":{"value":{"property":"text"},"pattern":{"literal":{"text":{"expr":{"param":"p"}},"case_insensitive":true}}}}',
);
assert.deepEqual(
  parsed(
    readBatch().varAs(
      "hits",
      g()
        .nWhere(SourcePredicate.matches("text", GrepPattern.regex("rs\\d+")))
        .count(),
    ),
  ).entries[0].query.root.count.input,
  {
    nodes_where: {
      predicate: {
        matches: { value: { property: "text" }, pattern: { regex: { text: { value: { string: "rs\\d+" } }, case_insensitive: false } } },
      },
    },
  },
);

const index = writeBatch().varAs("idx", g().createVectorIndexNodes("Doc", "embedding", 3, VectorDistanceMetric.Cosine, "tenant_id"));
assert.deepEqual(parsed(index).entries[0].query.root, {
  create_index: {
    spec: { node_vector: { label: "Doc", property: "embedding", dimension: 3, metric: "cosine", tenant_property: "tenant_id" } },
    if_not_exists: true,
  },
});
assert.throws(() => IndexSpec.nodeVector("Doc", "embedding", 0, VectorDistanceMetric.Cosine), TypeError);
assert.deepEqual(JSON.parse(stringifyJson(IndexSpec.nodeEquality("User", "email"))), {
  node_equality: { label: "User", property: "email", unique: false },
});
assert.deepEqual(JSON.parse(stringifyJson(IndexSpec.nodeUniqueEquality("User", "email"))), {
  node_equality: { label: "User", property: "email", unique: true },
});
assert.deepEqual(JSON.parse(stringifyJson(IndexSpec.edgeEquality("PAID", "eventId"))), {
  edge_equality: { label: "PAID", property: "eventId" },
});
assert.deepEqual(JSON.parse(stringifyJson(IndexSpec.edgeUniqueEquality("PAID", "eventId"))), {
  edge_unique_equality: { label: "PAID", property: "eventId" },
});
assert.deepEqual(JSON.parse(stringifyJson(IndexSpec.nodeSubstring("Resource", "payload"))), {
  node_substring: { label: "Resource", source: { property: "payload" } },
});
assert.deepEqual(JSON.parse(stringifyJson(IndexSpec.edgeSubstring("CALLS", "body"))), {
  edge_substring: { label: "CALLS", source: { property: "body" } },
});
assert.deepEqual(JSON.parse(stringifyJson(IndexSpec.nodeSubstringAllStrings("Resource"))), {
  node_substring: { label: "Resource", source: "all_strings" },
});
assert.deepEqual(JSON.parse(stringifyJson(IndexSpec.edgeSubstringAllStrings("CALLS"))), {
  edge_substring: { label: "CALLS", source: "all_strings" },
});

const params = defineParams({
  tenant_id: param.string(),
  limit: param.i64(),
  created_after: param.dateTime(),
  labels: param.object({ status: param.string() }),
});

function readQuery(p: typeof params) {
  return readBatch()
    .varAs(
      "users",
      g()
        .nWithLabel("User")
        .where(Predicate.eqParam("tenantId", "tenant_id"))
        .where(Predicate.gteParam("created_at", "created_after"))
        .limit(p.limit)
        .valueMap(["$id", "name", "tenantId"]),
    )
    .returning(["users"]);
}

const writeParams = defineParams({
  data: param.array(param.object()),
});

function writeQuery(p: typeof writeParams) {
  return writeBatch()
    .forEachParam("data", writeBatch().varAs("created", g().addN("User", { name: PropertyInput.param("name"), payload: p.data })))
    .returning(["created"]);
}

const request = readQuery(params).toQueryRequest(
  params,
  {
    tenant_id: "acme",
    limit: 25n,
    created_after: DateTime.parseRfc3339("2026-04-05T12:34:56.789+02:00"),
    labels: { status: "active" },
  },
  { queryName: "read_query" },
);
const requestJson = JSON.parse(request.toJsonString());
assert.deepEqual(requestJson.parameter_types.labels, { object: { status: "string" } });
assert.equal(requestJson.request_type, "read");
assert.equal(requestJson.query_name, "read_query");
assert.deepEqual(Object.keys(requestJson.query), ["read"]);
assert.deepEqual(requestJson.query.read.returns, ["users"]);
assert.deepEqual(requestJson.parameters, {
  tenant_id: "acme",
  limit: 25,
  created_after: "2026-04-05T10:34:56.789Z",
  labels: { status: "active" },
});
assert.deepEqual(requestJson.parameter_types.limit, "i64");
const writeRequestJson = JSON.parse(writeQuery(writeParams).toQueryJson(writeParams, { data: [{ name: "Alice" }] }));
assert.deepEqual(Object.keys(writeRequestJson.query), ["write"]);
assert.deepEqual(writeRequestJson.query.write.returns, ["created"]);
assert.deepEqual(JSON.parse(readQuery(params).toJsonString()).entries[0].query.name, "users");
assert.equal(writeQuery(writeParams).toQueryBytes(writeParams, { data: [{ name: "Alice" }] }) instanceof Uint8Array, true);
assert.equal(readBatch().varAs("count", g().nWithLabel("User").count()).toQueryJson().includes('"request_type":"read"'), true);
const atomicTyped = QueryRequest.read(readBatch())
  .withTypedParameter("flag", QueryParamType.bool(), true)
  .withTypedParameter("score", QueryParamType.f32(), 1.1);
assert.deepEqual(parsed(atomicTyped).parameters, { flag: true, score: Math.fround(1.1) });
assert.deepEqual(parsed(atomicTyped).parameter_types, { flag: "bool", score: "f32" });
assert.throws(() => atomicTyped.withTypedParameter("flag", QueryParamType.bool(), false), /duplicate parameter/);
assert.equal(QueryRequest.read(readBatch()).searchConsistency, SearchConsistency.Strong);
assert.equal(QueryRequest.read(readBatch()).toJsonString().includes("search_consistency"), false);
assert.equal(parsed(QueryRequest.read(readBatch()).withSearchConsistency(SearchConsistency.Eventual)).search_consistency, "eventual");
assert.equal(
  QueryRequest.read(readBatch()).withSearchConsistency(SearchConsistency.Strong).toJsonString().includes("search_consistency"),
  false,
);
assert.equal(
  JSON.parse(
    readQuery(params).toQueryJson(
      params,
      { tenant_id: "acme", limit: 1n, created_after: DateTime.fromMillis(0), labels: { status: "active" } },
      {
        searchConsistency: SearchConsistency.Eventual,
      },
    ),
  ).search_consistency,
  "eventual",
);
assert.throws(() => QueryRequest.write(writeBatch()).withSearchConsistency(SearchConsistency.Eventual), /only valid for read requests/);
assert.throws(
  () => writeQuery(writeParams).toQueryJson(writeParams, { data: [] }, { searchConsistency: SearchConsistency.Eventual }),
  /only valid for read requests/,
);
assert.throws(() => QueryRequest.read(readBatch()).withSearchConsistency("sometimes" as SearchConsistency), /unknown search consistency/);
for (const input of [1_776_000_000_000, 1_776_000_000_000n, DateTime.fromMillis(1_776_000_000_000), "2026-04-12T15:20:00+02:00"]) {
  const typed = parsed(QueryRequest.read(readBatch()).withTypedParameter("created_after", QueryParamType.dateTime(), input));
  const schema = parsed(
    readQuery(params).toQueryRequest(params, { tenant_id: "acme", limit: 1n, created_after: input, labels: { status: "active" } }),
  );
  assert.equal(typed.parameters.created_after, "2026-04-12T13:20:00.000Z");
  assert.equal(typed.parameters.created_after, schema.parameters.created_after);
}
assert.deepEqual(
  parsed(
    QueryRequest.read(readBatch()).withTypedParameter("window", QueryParamType.array(QueryParamType.dateTime()), [
      0,
      DateTime.fromMillis(1),
    ]),
  ).parameters.window,
  ["1970-01-01T00:00:00.000Z", "1970-01-01T00:00:00.001Z"],
);
for (const input of [true, {}, null, 1.5]) {
  assert.throws(() => QueryRequest.read(readBatch()).withTypedParameter("t", QueryParamType.dateTime(), input), TypeError);
}
assert.throws(() => QueryRequest.read(readBatch()).withTypedParameter("flag", QueryParamType.bool(), 1), /must be boolean/);
assert.throws(() => QueryRequest.read(readBatch()).withTypedParameter("bytes", QueryParamType.bytes(), "AQID"), QueryError);
assert.throws(
  () => QueryRequest.read(readBatch()).withTypedParameter("score", QueryParamType.f32(), Number.MAX_VALUE),
  /outside the f32 range/,
);
assert.throws(() => QueryRequest.read(readBatch()).withTypedParameter("score", QueryParamType.f64(), Number.NaN), /must be finite/);
// Untyped, value and object params rebuild objects from their own fields, which scrambles bytes and class instances.
for (const payload of [new Uint8Array([1, 2, 3]), Buffer.from([1, 2, 3])]) {
  assert.throws(() => QueryRequest.read(readBatch()).withUntypedParameter("payload", payload), QueryError);
  assert.throws(() => QueryRequest.read(readBatch()).withTypedParameter("payload", QueryParamType.value(), payload), QueryError);
  assert.throws(() => QueryRequest.read(readBatch()).withTypedParameter("row", QueryParamType.object(), { payload }), QueryError);
}
for (const value of [DateTime.fromMillis(1000), PropertyValue.i64(5), new Map([["a", 1]]), new Float32Array([0.5])]) {
  assert.throws(() => QueryRequest.read(readBatch()).withUntypedParameter("value", value), /parameter 'value' must be JSON-compatible/);
  assert.throws(
    () => QueryRequest.read(readBatch()).withTypedParameter("row", QueryParamType.object(), { nested: [value] }),
    /parameter 'row\.nested\[0\]' must be JSON-compatible/,
  );
}
assert.deepEqual(
  JSON.parse(
    QueryRequest.read(readBatch())
      .withUntypedParameter("value", { a: 1, b: Object.assign(Object.create(null) as object, { c: [true] }) })
      .toJsonString(),
  ).parameters.value,
  { a: 1, b: { c: [true] } },
);
assert.throws(
  () => QueryRequest.read(readBatch()).withUntypedParameter("raw", true).withTypedParameter("typed", QueryParamType.bool(), true),
  /cannot be mixed/,
);
assert.throws(
  () => QueryRequest.read(readBatch()).withTypedParameter("typed", QueryParamType.bool(), true).withUntypedParameter("raw", true),
  /cannot be mixed/,
);
assert.equal(write.toJsonString(), stringifyJson(write));
assert.equal(write.toJsonBytes() instanceof Uint8Array, true);
assert.throws(
  () =>
    readQuery(params).toQueryJson(params, {
      tenant_id: "acme",
      limit: 25n,
      created_after: DateTime.parseRfc3339("2026-04-05T12:34:56.789+02:00"),
      labels: { status: 1 },
    } as never),
  TypeError,
);

// Typed object fields: each field converts by its schema and declares its
// type, so a datetime field inside bulk rows binds as a datetime.
const rowParams = defineParams({
  rows: param.array(
    param.object({
      email: param.string(),
      at: param.dateTime(),
      audit: param.object({ seenAt: param.dateTime(), note: param.value() }),
    }),
  ),
});
const rowRequest = JSON.parse(
  writeBatch()
    .forEachParam(
      "rows",
      writeBatch().varAs("user", g().addN("User", { email: PropertyInput.param("email"), at: PropertyInput.param("at") })),
    )
    .toQueryJson(rowParams, {
      rows: [
        { email: "a@example.com", at: "2026-06-01T05:00:00+09:00", audit: { seenAt: DateTime.fromMillis(0), note: null } },
        { email: "b@example.com", at: 1_000, audit: { seenAt: "2026-06-01T00:00:00.250Z", note: "text" } },
      ],
    }),
);
assert.deepEqual(rowRequest.parameter_types, {
  rows: { array: { object: { email: "string", at: "date_time", audit: { object: { seenAt: "date_time", note: "value" } } } } },
});
assert.deepEqual(rowRequest.parameters.rows, [
  { email: "a@example.com", at: "2026-05-31T20:00:00.000Z", audit: { seenAt: "1970-01-01T00:00:00.000Z", note: null } },
  { email: "b@example.com", at: "1970-01-01T00:00:01.000Z", audit: { seenAt: "2026-06-01T00:00:00.250Z", note: "text" } },
]);
const rowInput = (row: Record<string, unknown>) => ({ rows: [row] }) as never;
const validRow = { email: "a@example.com", at: "2026-06-01T00:00:00Z", audit: { seenAt: "2026-06-01T00:00:00Z", note: 1 } };
assert.throws(() => writeBatch().toQueryJson(rowParams, rowInput({ ...validRow, at: "2026-06-01" })), /RFC3339|datetime/i);
assert.throws(() => writeBatch().toQueryJson(rowParams, rowInput({ ...validRow, at: null })));
assert.throws(
  () => writeBatch().toQueryJson(rowParams, rowInput({ email: "a@example.com", audit: validRow.audit })),
  /parameter 'rows\[0\]' fields do not match its declared fields \(missing: \["at"\], undeclared: \[\]\)/,
);
assert.throws(
  () => writeBatch().toQueryJson(rowParams, rowInput({ ...validRow, createdAt: "2026-06-01T00:00:00Z" })),
  /undeclared: \["createdAt"\]/,
);
assert.throws(
  () => writeBatch().toQueryJson(rowParams, rowInput({ ...validRow, audit: { seenAt: "2026-06-01T00:00:00Z" } })),
  /'rows\[0\].audit'/,
);
assert.throws(() => writeBatch().toQueryJson(rowParams, { rows: ["not an object"] } as never), /'rows\[0\]' must be object/);
// The wire type normalizes JSON values the same way.
const typedRows = QueryParamType.array(QueryParamType.object({ at: QueryParamType.dateTime(), n: QueryParamType.i64() }));
assert.deepEqual(typedRows.toJSON(), { array: { object: { at: "date_time", n: "i64" } } });
assert.equal(typedRows.inner?.variant, "Record");
assert.deepEqual(Object.keys(typedRows.inner?.fields ?? {}), ["at", "n"]);
assert.deepEqual(
  parsed(QueryRequest.write(writeBatch()).withTypedParameter("rows", typedRows, [{ at: "2026-06-01T05:00:00+09:00", n: 1 }])).parameters,
  { rows: [{ at: "2026-05-31T20:00:00.000Z", n: 1 }] },
);
assert.throws(() => QueryRequest.write(writeBatch()).withTypedParameter("rows", typedRows, [{ at: "nope", n: 1 }]));
assert.throws(
  () => QueryRequest.write(writeBatch()).withTypedParameter("rows", typedRows, [{ at: "2026-06-01T00:00:00Z" }]),
  /missing: \["n"\]/,
);
assert.throws(() => QueryParamType.object({}), /at least one field/);
assert.throws(() => QueryParamType.object({ at: "date_time" as never }), /must be a parameter type/);
assert.throws(() => param.object({}), /at least one field/);
assert.throws(() => QueryParamType.object({ "": QueryParamType.string() }), /field name must not be empty/);
assert.throws(() => QueryParamType.object({ at: QueryParamType.dateTime(), "": QueryParamType.string() }), /field name must not be empty/);
assert.throws(() => param.object({ at: param.dateTime(), "": param.string() }), /field name must not be empty/);
assert.throws(() => param.object(param.string() as never), /must be a parameter type/);
assert.deepEqual(QueryParamType.object().toJSON(), "object");
assert.deepEqual(param.object().toJSON(), "object");
// The chef prompt's bulk-seed pattern: typed rows, with an optional column.
const seedParams = defineParams({
  data: param.array(param.object({ name: param.string(), deletedAt: param.nullable(param.dateTime()) })),
});
const seedRequest = JSON.parse(
  writeBatch().toQueryJson(seedParams, {
    data: [
      { name: "Ada", deletedAt: null },
      { name: "Grace", deletedAt: "2026-06-01T05:00:00+09:00" },
    ],
  }),
);
assert.deepEqual(seedRequest.parameter_types, {
  data: { array: { object: { name: "string", deletedAt: { nullable: "date_time" } } } },
});
assert.deepEqual(seedRequest.parameters.data, [
  { name: "Ada", deletedAt: null },
  { name: "Grace", deletedAt: "2026-05-31T20:00:00.000Z" },
]);
// A nullable field may be omitted (or `undefined`, which JSON drops) and stays
// absent, as the server keeps it; a field that is not nullable must be
// present, an undeclared one is rejected, and a set value is still checked.
assert.deepEqual(
  JSON.parse(
    writeBatch().toQueryJson(seedParams, {
      data: [{ name: "Ada" }, { name: "Bea", deletedAt: undefined }, { name: "Grace", deletedAt: "2026-06-01T05:00:00+09:00" }],
    }),
  ).parameters.data,
  [{ name: "Ada" }, { name: "Bea" }, { name: "Grace", deletedAt: "2026-05-31T20:00:00.000Z" }],
);
assert.throws(
  () => writeBatch().toQueryJson(seedParams, { data: [{ deletedAt: null }] } as never),
  /missing: \["name"\], undeclared: \[\]/,
);
assert.throws(() => writeBatch().toQueryJson(seedParams, { data: [{ name: undefined }] } as never), /missing: \["name"\]/);
assert.throws(
  () => writeBatch().toQueryJson(seedParams, { data: [{ name: "Ada", note: 1 }] } as never),
  /missing: \[\], undeclared: \["note"\]/,
);
assert.throws(() => writeBatch().toQueryJson(seedParams, { data: [{ name: "Ada", deletedAt: "2026-06-01" }] }), /RFC3339|datetime/i);
// The wire type follows the same rule.
const optionalRows = QueryParamType.array(
  QueryParamType.object({ at: QueryParamType.nullable(QueryParamType.dateTime()), n: QueryParamType.i64() }),
);
assert.deepEqual(
  parsed(QueryRequest.write(writeBatch()).withTypedParameter("rows", optionalRows, [{ n: 1 }, { at: null, n: 2 }])).parameters,
  { rows: [{ n: 1 }, { at: null, n: 2 }] },
);
assert.throws(() => QueryRequest.write(writeBatch()).withTypedParameter("rows", optionalRows, [{ at: null }]), /missing: \["n"\]/);
// With several bad fields, the first in name order is reported, as the server
// and every other SDK report it, whatever order the fields were declared in.
assert.throws(
  () =>
    QueryRequest.read(readBatch()).withTypedParameter(
      "row",
      QueryParamType.object({ z: QueryParamType.string(), a: QueryParamType.string() }),
      { z: 1, a: 1 },
    ),
  /parameter 'row\.a' must be string/,
);
assert.throws(
  () =>
    readBatch().toQueryJson(defineParams({ row: param.object({ z: param.string(), a: param.string() }) }), {
      row: { a: 1, z: 1 },
    } as never),
  /parameter 'row\.a' must be string/,
);
const nullableType = QueryParamType.nullable(QueryParamType.dateTime());
assert.deepEqual(nullableType.toJSON(), { nullable: "date_time" });
assert.equal(nullableType.inner?.variant, "DateTime");
assert.equal(param.nullable(param.i64()).inner?.kind, "I64");
assert.deepEqual(
  parsed(
    QueryRequest.read(readBatch())
      .withTypedParameter("a", nullableType, null)
      .withTypedParameter("b", QueryParamType.array(nullableType), [null, "2026-06-01T05:00:00+09:00"]),
  ).parameters,
  { a: null, b: [null, "2026-05-31T20:00:00.000Z"] },
);
// Typed datetimes take millisecond timestamps, and so does their nullable form.
assert.equal(parsed(QueryRequest.read(readBatch()).withTypedParameter("a", nullableType, 1)).parameters.a, "1970-01-01T00:00:00.001Z");
assert.throws(() => QueryRequest.read(readBatch()).withTypedParameter("a", nullableType, true), TypeError);

const bytesParams = defineParams({ payload: param.bytes() });
assert.throws(() => readBatch().toQueryJson(bytesParams, { payload: new Uint8Array([1, 2, 3]) }), QueryError);

assert.equal(stringifyJson(PropertyValue.i64(9223372036854775807n)), '{"i64":9223372036854775807}');
assert.equal(stringifyJson(QueryValue.i64(9223372036854775807n)), "9223372036854775807");
const i64Params = defineParams({ value: param.i64() });
for (const value of [-(1n << 63n), (1n << 63n) - 1n]) {
  assert.doesNotThrow(() => PropertyValue.i64(value));
  assert.doesNotThrow(() => PropertyValue.from(i64(value)));
  assert.doesNotThrow(() => QueryValue.i64(value));
  assert.doesNotThrow(() => QueryRequest.read(readBatch()).withUntypedParameter("value", value));
}
for (const value of [-(1n << 63n) - 1n, 1n << 63n]) {
  assert.throws(() => i64(value), /signed 64-bit range/);
  assert.throws(() => PropertyValue.i64(value), /signed 64-bit range/);
  assert.throws(() => PropertyValue.i64Array([value]), /signed 64-bit range/);
  assert.throws(() => QueryValue.i64(value), /signed 64-bit range/);
  assert.throws(() => QueryRequest.read(readBatch()).withTypedParameter("value", QueryParamType.i64(), value), /signed 64-bit range/);
  assert.throws(() => readBatch().toQueryJson(i64Params, { value }), /signed 64-bit range/);
  // The server reads an integer past i64 as a float, so untyped and JSON-shaped params must refuse it too.
  assert.throws(() => QueryRequest.read(readBatch()).withUntypedParameter("value", value), /signed 64-bit range/);
  assert.throws(() => QueryRequest.read(readBatch()).withTypedParameter("value", QueryParamType.value(), value), /signed 64-bit range/);
  assert.throws(
    () => QueryRequest.read(readBatch()).withTypedParameter("value", QueryParamType.object(), { nested: [value] }),
    /signed 64-bit range/,
  );
}

assert.deepEqual(parsed(Expr.case([WhenThen(Predicate.isNotNull("email"), Expr.prop("email"))], Expr.val("missing"))), {
  case: {
    when_then: [{ when: { is_not_null: { property: "email" } }, then: { property: "email" } }],
    else_expr: { constant: { string: "missing" } },
  },
});

assert.deepEqual(
  parsed(
    g()
      .n([1n, 2n])
      .repeat(RepeatConfig.new(sub().out()).times(2))
      .union([sub().out("FOLLOWS")])
      .coalesce([sub().out("LIKES")])
      .optional(sub().out("POSTED")),
  ).root.optional.input.coalesce.input.union.input.repeat,
  {
    input: { nodes: { reference: { ids: [1, 2] } } },
    config: {
      traversal: { root: { out: { input: "context" } } },
      times: 2,
      emit: "none",
      max_depth: 100,
    },
  },
);

const droppedEdges = g().e([1, 2]).drop();
const droppedEdgeState: "edges" = droppedEdges.state;
const droppedEdgeMode: "write" = droppedEdges.mode;
assert.equal(droppedEdgeState, "edges");
assert.equal(droppedEdgeMode, "write");
assert.deepEqual(parsed(droppedEdges.intoAst()), { drop: { input: parsed(g().e([1, 2]).intoAst()) } });
assert.equal(g().n(1).drop().state, "nodes");

// The engine returns the new edges from addE and the input rows from property mutations,
// so the declared stream state has to follow: it picks the node or edge form of later steps.
const addedEdges = g().n(1).addE("LINKS_TO", 2);
const addedEdgeState: "edges" = addedEdges.state;
const addedEdgeMode: "write" = addedEdges.mode;
assert.equal(addedEdgeState, "edges");
assert.equal(addedEdgeMode, "write");
assert.deepEqual(Object.keys(parsed(addedEdges.vectorSearch("LINKS_TO", "embedding", [1, 0], 1).intoAst())), [
  "vector_search_edges_within",
]);
assert.deepEqual(Object.keys(parsed(addedEdges.textSearch("LINKS_TO", "note", "graph", 1).intoAst())), ["text_search_edges_within"]);
const hybridAfterAddE = addedEdges.hybridSearch(
  "LINKS_TO",
  HybridVectorArm.of("embedding", [1, 0], 1),
  HybridTextArm.of("note", "graph", 1),
  1,
);
const hybridAfterAddEMode: "write" = hybridAfterAddE.mode;
assert.equal(hybridAfterAddEMode, "write");
assert.deepEqual(Object.keys(parsed(hybridAfterAddE.intoAst())), ["hybrid_search_edges_within"]);
const edgeSetState: "edges" = g().e(1).setProperty("rank", 1).state;
const edgeRemoveState: "edges" = g().e(1).removeProperty("rank").state;
const addedEdgeSetState: "edges" = addedEdges.setProperty("rank", 1).removeProperty("rank").state;
const nodeSetState: "nodes" = g().n(1).setProperty("rank", 1).state;
const nodeRemoveState: "nodes" = g().n(1).removeProperty("rank").state;
assert.deepEqual(
  [edgeSetState, edgeRemoveState, addedEdgeSetState, nodeSetState, nodeRemoveState],
  ["edges", "edges", "edges", "nodes", "nodes"],
);
assert.equal(g().e(1).setProperty("rank", 1).mode, "write");
assert.equal(g().e(1).removeProperty("rank").mode, "write");
assert.deepEqual(Object.keys(parsed(g().e(1).setProperty("rank", 1).textSearch("LINKS_TO", "note", "graph", 1).intoAst())), [
  "text_search_edges_within",
]);
