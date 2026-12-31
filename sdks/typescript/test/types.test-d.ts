import {
  AccessDiagnostic,
  BindingProjection,
  Client,
  CypherExplanation,
  CypherResponse,
  DateTime,
  GrepPattern,
  HybridTextArm,
  HybridVectorArm,
  ParamSchema,
  QueryExplanation,
  QueryParamType,
  QueryRequest,
  ReadBatch,
  SelectedIndex,
  SqlMappings,
  StatementRequest,
  Traversal,
  WriteBatch,
  defineParams,
  g,
  param,
  readBatch,
  sub,
  writeBatch,
} from "../src/index.js";

const readParams = defineParams({
  tenant: param.string(),
  limit: param.i64(),
  createdAfter: param.dateTime(),
  scores: param.array(param.f64()),
  labels: param.object({ status: param.string() }),
});

const writeParams = defineParams({
  values: param.array(param.object()),
  rows: param.array(param.object({ at: param.dateTime(), n: param.i64() })),
  optional: param.array(param.object({ deletedAt: param.nullable(param.dateTime()) })),
});

function directFindUsers(p: typeof readParams) {
  return readBatch().varAs("users", g().nWithLabel("User").limit(p.limit));
}

const directBatch = directFindUsers(readParams);

directBatch.toJsonString();
directBatch.toQueryRequest({ queryName: "find_users" });
directBatch.toQueryRequest(readParams, {
  tenant: "acme",
  limit: 10n,
  createdAfter: DateTime.fromMillis(0),
  scores: [1, 2],
  labels: { status: "active" },
});
directBatch.toQueryJson(
  readParams,
  {
    tenant: "acme",
    limit: 10,
    createdAfter: "2026-01-01T00:00:00Z",
    scores: [1, 2],
    labels: { status: "active" },
  },
  {
    queryName: "find_users",
  },
);
writeBatch()
  .varAs("users", g().addN("User", { payload: writeParams.values }))
  .toQueryBytes(writeParams, {
    values: [{ id: 1, nested: { ok: true } }],
    rows: [{ at: DateTime.fromMillis(0), n: 1 }],
    optional: [{ deletedAt: null }, { deletedAt: DateTime.fromMillis(0) }, {}],
  });
readBatch().varAs("count", g().nWithLabel("User").count()).toQueryJson();
readBatch()
  .varAs(
    "bindings",
    g()
      .nWithLabel("Service")
      .bind("service")
      .optional(sub().in("CREATES").bind("deployment"))
      .projectDistinctBindings([
        BindingProjection.binding("service", "$id", "service_id"),
        BindingProjection.coalesce(
          [BindingProjection.bindingRef("deployment", "$id"), BindingProjection.bindingRef("service", "$id")],
          "workload_id",
        ),
      ]),
  )
  .toQueryJson();

// @ts-expect-error missing direct query parameters
directBatch.toQueryJson(readParams, { tenant: "acme" });

// @ts-expect-error unknown direct query parameter
directBatch.toQueryJson(readParams, { tenant: "acme", limit: 10, createdAfter: 0, scores: [], labels: { status: "a" }, extra: true });

// @ts-expect-error wrong direct query object parameter
directBatch.toQueryJson(readParams, { tenant: "acme", limit: 10, createdAfter: 0, scores: [], labels: { status: 1 } });

// @ts-expect-error wrong direct query array parameter
directBatch.toQueryJson(readParams, { tenant: "acme", limit: 10, createdAfter: 0, scores: ["bad"], labels: { status: "a" } });

// @ts-expect-error typed object fields are required
directBatch.toQueryJson(readParams, { tenant: "acme", limit: 10, createdAfter: 0, scores: [], labels: {} });

// @ts-expect-error a typed datetime field rejects a boolean
writeBatch().toQueryJson(writeParams, { values: [], rows: [{ at: true, n: 1 }], optional: [] });

// @ts-expect-error a datetime field rejects null unless declared nullable
writeBatch().toQueryJson(writeParams, { values: [], rows: [{ at: null, n: 1 }], optional: [] });

// @ts-expect-error only a nullable field may be omitted
writeBatch().toQueryJson(writeParams, { values: [], rows: [{ n: 1 }], optional: [] });

// @ts-expect-error an omittable field still rejects an undeclared one beside it
writeBatch().toQueryJson(writeParams, { values: [], rows: [], optional: [{ extra: 1 }] });

readBatch().varAs("hits", g().nWithLabel("Doc").grep("Doc", "body", GrepPattern.regex("a+")).limit(5));
readBatch().varAs("hits", g().eWithLabel("CITES").grep("CITES", "note", GrepPattern.literalParam("needle").caseInsensitive()));

// @ts-expect-error grep needs a node or edge stream
g().grep("Doc", "body", GrepPattern.literal("x"));

const hybridVector = HybridVectorArm.of("embedding", [1, 0], 10);
const hybridText = HybridTextArm.of("body", "graph", 10);
const hybridSourceNodes: Traversal<"nodes", "read"> = g().hybridSearchNodes("Doc", hybridVector, hybridText, 5, { rrfK: 10 });
const hybridSourceEdges: Traversal<"edges", "read"> = g().hybridSearchEdges("CITES", hybridVector, hybridText, 5);
const hybridWithinNodes: Traversal<"nodes", "read"> = g().nWithLabel("Doc").hybridSearch("Doc", hybridVector, hybridText, 5);
const hybridWithinEdges: Traversal<"edges", "read"> = g().eWithLabel("CITES").hybridSearch("CITES", hybridVector, hybridText, 5);
readBatch().varAs("hits", hybridSourceNodes.limit(2));
void [hybridSourceEdges, hybridWithinNodes, hybridWithinEdges];

// @ts-expect-error hybridSearch needs a node or edge stream
g().hybridSearch("Doc", hybridVector, hybridText, 5);

// @ts-expect-error hybridSearch cannot follow a terminal step
g().nWithLabel("Doc").count().hybridSearch("Doc", hybridVector, hybridText, 5);

// @ts-expect-error rrfK is a number
g().hybridSearchNodes("Doc", hybridVector, hybridText, 5, { rrfK: "60" });

// @ts-expect-error write traversal is rejected by read batches
readBatch().varAs("created", g().addN("User", {}));

// @ts-expect-error parameter schemas are factory-created closed values
new ParamSchema("Array");

// @ts-expect-error wire parameter types are factory-created closed values
new QueryParamType("Array");

// @ts-expect-error read batches cannot be directly constructed
new ReadBatch();

// @ts-expect-error write batches cannot be directly constructed
new WriteBatch();

// @ts-expect-error read and write batches are nominally distinct
const writeFromRead: WriteBatch = readBatch();
void writeFromRead;

// @ts-expect-error read requests require a nominal read batch
QueryRequest.read(writeBatch());

// @ts-expect-error write requests require a nominal write batch
QueryRequest.write(readBatch());

export async function queryExplainApi(client: Client) {
  const request = QueryRequest.read(
    readBatch().varAs("edges", g().eWithLabel("REL").has("namespace", "ns").has("stableKey", "k1")).returning(["edges"]),
  );
  const explanation: QueryExplanation = await client.explainQuery(request);
  const accesses: AccessDiagnostic[] | undefined = explanation.accesses;
  const firstIndex: SelectedIndex | undefined = accesses?.[0]?.indexes?.[0];
  const warmed: QueryExplanation | undefined = await client.requestBuilder().warmOnly().query(request).explain();
  // @ts-expect-error builder explanations must be checked before use
  const unchecked: QueryExplanation = await client.requestBuilder().query(request).explain();
  return { explanation, accesses, firstIndex, warmed, unchecked };
}

export async function cypherApi(client: Client) {
  const request: StatementRequest = client.requestBuilder().writerOnly().shouldAwaitDurability(false).cypher("RETURN $x AS x", { x: 1n });
  const response: CypherResponse = await request.send();
  // A builder explanation is absent after a Helix Cloud warm-only 204.
  const warmed: CypherExplanation | undefined = await client.requestBuilder().warmOnly().cypher("MATCH (n) RETURN n").explain();
  // @ts-expect-error builder explanations must be checked before use
  const unchecked: CypherExplanation = await client.requestBuilder().cypher("MATCH (n) RETURN n").explain();
  const explanation: CypherExplanation = await client.explainCypher("MATCH (n) RETURN n");
  const effect: "Read" | "Write" = explanation.effect;
  const planner: unknown = explanation.planner;
  const direct: [CypherResponse, CypherExplanation] = [
    await client.cypher("RETURN 1 AS x"),
    await client.explainCypher("RETURN 1 AS x", {}, "name"),
  ];

  // @ts-expect-error Cypher parameters are a map of names to values
  client.cypher("RETURN $x AS x", "x");

  // @ts-expect-error the query name is a string
  client.explainCypher("RETURN 1 AS x", {}, 1);

  return { response, warmed, unchecked, effect, planner, direct };
}

export async function sqlApi(client: Client) {
  const mappings: SqlMappings = { tables: { people: "Person" }, joinColumns: { "people.team_id": "MEMBER_OF" } };
  const request: StatementRequest = client.requestBuilder().writerOnly().sql("INSERT INTO people (name) VALUES (?)", ["Ada"], mappings);
  const response: CypherResponse = await request.send();
  const named: CypherResponse = await client.sql("SELECT p.name FROM people p WHERE p.age > :age", { age: 30n }, mappings, "adults");
  const plain: CypherResponse = await client.sql("SELECT 1");
  const explanation: CypherExplanation = await client.explainSql("SELECT 1");
  const warmed: CypherExplanation | undefined = await client.requestBuilder().warmOnly().sql("SELECT 1").explain();

  // @ts-expect-error SQL parameters are a list or a map of names to values
  client.sql("SELECT ?", "x");

  // @ts-expect-error mappings name tables and join columns
  client.sql("SELECT 1", [], { labels: {} });

  // @ts-expect-error the query name is a string
  client.explainSql("SELECT 1", [], {}, 1);

  return { response, named, plain, explanation, warmed };
}

export function mutationStreamStates() {
  const added: Traversal<"edges", "write"> = g().n(1).addE("LINKS_TO", 2);
  const edgeSet: Traversal<"edges", "write"> = g().e(1).setProperty("rank", 1);
  const edgeRemoved: Traversal<"edges", "write"> = g().e(1).removeProperty("rank");
  const nodeSet: Traversal<"nodes", "write"> = g().n(1).setProperty("rank", 1);
  const nodeRemoved: Traversal<"nodes", "write"> = g().n(1).removeProperty("rank");

  // @ts-expect-error addE returns the new edges, not the source nodes
  const addedAsNodes: Traversal<"nodes", "write"> = g().n(1).addE("LINKS_TO", 2);

  // @ts-expect-error setting a property on edges returns those edges
  const edgeSetAsNodes: Traversal<"nodes", "write"> = g().e(1).setProperty("rank", 1);

  // @ts-expect-error removing a property from edges returns those edges
  const edgeRemovedAsNodes: Traversal<"nodes", "write"> = g().e(1).removeProperty("rank");

  return { added, edgeSet, edgeRemoved, nodeSet, nodeRemoved, addedAsNodes, edgeSetAsNodes, edgeRemovedAsNodes };
}
