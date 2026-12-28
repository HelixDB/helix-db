# @helix-db/helix-db

TypeScript query DSL and client for HelixDB. The SDK emits the same query JSON
AST as the Rust, Go, and Python SDKs and can execute it over HTTP or against an
embedded database.

## Quick Start

```ts
import { Client, Predicate, defineParams, g, param, readBatch } from "@helix-db/helix-db";

const params = defineParams({
  tenantId: param.string(),
  limit: param.i64(),
});

function findUsers(p = params) {
  return readBatch()
    .varAs("users", g().nWithLabel("User").where(Predicate.eq("tenantId", p.tenantId)).limit(p.limit).valueMap(["$id", "name"]))
    .returning(["users"]);
}

const request = findUsers().toQueryRequest(params, {
  tenantId: "acme",
  limit: 25n,
});
const rows = await new Client("http://localhost:6969").query(request).send();
```

Query builders are normal functions returning `ReadBatch` or `WriteBatch`.
The request helpers are:

```ts
findUsers().toQueryRequest(params, { tenantId: "acme", limit: 25n });
findUsers().toQueryJson(params, { tenantId: "acme", limit: 25n });
findUsers().toQueryBytes(params, { tenantId: "acme", limit: 25n });
```

All requests execute through `POST /v2/query`. The SDK does not expose stored
routes, registration, or query-bundle APIs.

## Clients

Server mode uses the built-in global `fetch`:

```ts
const client = Client.server("https://cluster.helix-db.com").withApiKey("hx_secret").withDatabaseId("db_123");
const result = await client.query<MyResponse>(request).send();
```

`withApiKey(...)` sends `Authorization: Bearer <key>` and `withDatabaseId(...)`
sends `x-helix-database-id` on every native and Cypher request. Helix Cloud
gateways can require the database ID on every query route, including both
Cypher routes, and reject requests without it with `tenant_id_required`.

Advanced server-only headers are available from `requestBuilder<R>()`:

```ts
await client.requestBuilder<MyResponse>().writerOnly().query(request).send();
await client.requestBuilder<void>().warmOnly().query(request).send();
await client.requestBuilder<MyResponse>().shouldAwaitDurability(true).query(request).send();
```

`warmOnly()` is read-only. It sends the ordinary read with
`X-Helix-Warm: true`; Helix Cloud fans it out to every eligible backend and
returns `204 No Content` with no query payload after at least one target
succeeds. Chain `writerOnly()` before `warmOnly()` to warm only the
authoritative writer. Warm writes return `400 Bad Request` before execution.
A standalone local warm read can return its normal query payload instead.

Embedded mode uses `@helix-db/helix-db-embedded`:

```sh
npm install @helix-db/helix-db @helix-db/helix-db-embedded
```

```ts
const client = await Client.embedded({ kind: "inMemory", database: "app" });
try {
  const result = await client.query<MyResponse>(request).send();
} finally {
  await client.close();
}
```

Pass a cache profile as the second argument when the default memory cache is
not appropriate. Vector-memory-only mode disables SlateDB and object-store
caches; it does not disable canonical persistence.

```ts
const client = await Client.embedded(
  { kind: "disk", root: "/data/helix", database: "app" },
  { vectorMemoryBytes: 256 * 1024 * 1024, mode: { kind: "vectorMemoryOnly" } },
);
```

`Client.embeddedReader(...)` opens an existing disk or object-storage database
read-only. Server request options are rejected in embedded mode.

Set `HELIXDB_EMBEDDED_NODE_PACKAGE` to load a compatible native package from a
different module specifier. The former `HELIXDB_UNIFFI_NODE_PACKAGE` name
remains supported as a deprecated compatibility alias.

`HelixError.kind` distinguishes `Network`, `Remote`, `Serialization`,
`InvalidUrl`, `InvalidRequest`, `EmbeddedUnavailable`, and `Embedded` failures.
`HelixError.code` preserves the static server or embedded code separately from
`details`. See the canonical
[query error-code reference](../../docs/database/helix-db/query-guides/error-handling.mdx).

For a `Network` failure, `HelixError.cause` is the original `fetch` error. In
Node.js its own `cause` carries the system error code, which separates a request
that was never sent (`ECONNREFUSED`, `ENOTFOUND`) from one with an unknown
outcome (`ECONNRESET`).

Remote errors expose `statusCode`, `code`, `serverMessage`, `serverDetails`, and
the decoded response `rawBody`. Retry idempotent reads after rate limits or
temporary server failures with backoff:

```ts
import { Client, HelixError, QueryRequest } from "@helix-db/helix-db";

const sleep = (milliseconds: number) => new Promise((resolve) => setTimeout(resolve, milliseconds));

async function sendReadWithRetry<T>(client: Client, readRequest: QueryRequest): Promise<T> {
  for (let attempt = 0; attempt < 3; attempt++) {
    try {
      return await client.query<T>(readRequest).send();
    } catch (error) {
      const retryable =
        error instanceof HelixError &&
        (error.isRateLimited() || (error.statusCode !== undefined && error.statusCode >= 500 && error.statusCode < 600));
      if (!retryable || attempt === 2) throw error;
      await sleep(100 * (attempt + 1));
    }
  }
  throw new Error("unreachable");
}
```

Version **3.1.0** publishes these structured HTTP error fields; the npm **3.0.4**
package does not expose them. Docker **v0.0.5** already returns confirmed
transaction conflicts as HTTP **409** with `error: "transaction_conflict"` and
a separate diagnostic in `msg`. This combination does not require a new server
image or an embedded package upgrade.

For write conflicts, reload the current state before rebuilding the mutation.
Do not blindly retry writes after server errors because the commit may have
succeeded before the response failed:

```ts
try {
  await client.query(writeRequest).send();
} catch (error) {
  if (error instanceof HelixError && error.statusCode === 409 && error.code === "transaction_conflict") {
    console.error("write conflict", error.serverMessage);
  }
  throw error;
}
```

An explicit `writer_fenced_commit_outcome_unknown` or Cloud
`write_outcome_unknown` (formerly `WRITE_OUTCOME_UNKNOWN`) response is distinct
from a confirmed conflict and can carry `retryable: false`. A `Network` error after sending a write has no known
commit outcome. Reconcile application state before retrying; the SDK does not
automatically replay mutations. Unknown future codes are preserved. Legacy
message-only responses retain their diagnostic without inventing a code.

Validation and authentication failures should be handled directly rather than
retried. `rawBody` retains the decoded response text before message fallbacks;
`details` preserves the previous fallback behavior.

## Release checks

The TypeScript SDK workflow builds and tests the npm artifact independently of
native bindings, PyPI, and crates.io. Run the installed-package checks locally:

```sh
npm ci
npm run check
npm run test:coverage
npm run test:package
node scripts/package-smoke.mjs --image ghcr.io/helixdb/helixdb:v0.0.5 --platform linux/arm64
node scripts/package-smoke.mjs --image ghcr.io/helixdb/helixdb:v0.0.5 --platform linux/amd64
```

The image checks start and remove an isolated memory-only container. They check
real conflicts through an installed tarball, successful writes, and atomicity.
The package checks also compile its public declarations and verify legacy errors,
future codes, explicit unknown outcomes, and a dropped response without replay.

Publish the validated `helix-db-typescript-node-24` artifact from the TypeScript
SDK workflow for the release commit using `npm publish <tarball> --access public`.
Then verify a fresh registry install with:

```sh
node scripts/package-smoke.mjs --package @helix-db/helix-db@4.1.0
```

## Parameter Schemas

Supported schemas are `param.bool()`, `param.i64()`, `param.f64()`,
`param.f32()`, `param.string()`, `param.dateTime()`, `param.bytes()`,
`param.value()`, `param.object()`, `param.object(fields)`,
`param.array(inner)`, and `param.nullable(inner)`.

`param.object()` accepts any object. `param.object({ at: param.dateTime(), name: param.string() })`
accepts objects with those fields and converts each by its schema, so a
`dateTime()` field inside `forEachParam` rows is stored as a datetime rather than text.
`param.nullable(param.dateTime())` also accepts `null`, for a column that is not set in
every row; a nullable field may also be omitted (or `undefined`), and then stays absent.

Parameter values and types are inserted into the request together. Unknown
parameters and invalid values are rejected before execution. JSON requests
cannot represent bytes parameters, so `param.bytes()` conversion returns
`QueryError.UnsupportedBytesParameter`.

Unnamed requests serialize `query_name: null`. Pass an optional name for logs
and diagnostics:

```ts
findUsers().toQueryJson(params, { tenantId: "acme", limit: 25n }, { queryName: "find_users" });
```

## Predicates

`Predicate.eq`, `neq`, `gt`, `gte`, `lt`, `lte`, and `between` accept literal
values or expressions. Use parameter helpers for request-specific values and
`Predicate.compare(...)` for arbitrary expression comparisons.

```ts
g().nWithLabel("User").where(Predicate.eqParam("email", "email"));
g()
  .nWithLabel("User")
  .where(Predicate.eq("email", Expr.param("email")));
```

## Traversal-scoped text search

Use `textSearch(...)` after a node or edge traversal to rank only the IDs in
that current stream. This is an exact BM25 prefilter, not a post-search limit:
the result is the same as searching the selected tenant partition exhaustively,
intersecting with the unique input IDs, and taking the deterministic top `k`.

BM25 statistics still come from the full tenant partition.

```ts
import { Expr, Predicate, PropertyInput, PropertyProjection, defineParams, g, param, readBatch } from "@helix-db/helix-db";

const searchParams = defineParams({
  tenantId: param.string(),
  query: param.string(),
  limit: param.i64(),
});

function searchVisibleDocuments(p = searchParams) {
  return readBatch()
    .varAs(
      "documents",
      g()
        .nWithLabel("Document")
        .where(Predicate.eq("tenantId", p.tenantId))
        .textSearchWith("Document", "body", PropertyInput.param("query"), Expr.param("limit"), PropertyInput.param("tenantId"))
        .project([PropertyProjection.renamed("$id", "id"), PropertyProjection.renamed("$score", "score"), PropertyProjection.new("title")]),
    )
    .returning(["documents"]);
}
```

Use the literal form as
`.textSearch("Document", "body", "graph databases", 10, "acme")`.
The same `textSearch` and `textSearchWith` methods work on edge streams and
emit `TextSearchEdgesWithin`. Source-level `textSearchNodes[With]` and
`textSearchEdges[With]` remain whole-partition searches.

Restricted results contain unique input IDs, return at most `k`, and order by
`$score` descending then entity ID ascending. The selected input row keeps its
bindings, path, and sack. An empty input returns without opening the text
index. More than 1,000,000 unique candidates is a query error. For a
tenant-scoped index, pass the same tenant partition used to build the candidate
stream.

## Grep

`grep(label, property, pattern)` keeps the current node or edge rows whose
String property matches a `GrepPattern`, and `Predicate.matches(property,
pattern)` filters on the same match without annotating rows.

```ts
import { BindingProjection, GrepPattern, g, readBatch } from "@helix-db/helix-db";

const evidence = readBatch()
  .varAs(
    "evidence",
    g()
      .textSearchNodes("Paper", "abstract", "olaparib", 10)
      .out("HAS_PARAGRAPH")
      .grep("Paragraph", "text", GrepPattern.regexParam("pattern"))
      .limit(20)
      .bind("hit")
      .projectBindings([BindingProjection.binding("hit", "$id", "paragraph"), BindingProjection.binding("hit", "$matches", "matches")]),
  )
  .returning(["evidence"]);
```

`GrepPattern.literal`, `regex`, `literalParam` and `regexParam` build patterns,
and `.caseInsensitive()` adds Unicode simple case folding.
Kept rows stay in input order and carry `$match_count` and `$matches` (the
first 16 matches as `{start, end, text}`, with code-point offsets). Rows of
another label, or whose property is missing or not a String, are dropped.
Patterns use Rust regex syntax, search unanchored, and may come from a request
parameter; the server rejects invalid patterns, and patterns that can match the
empty string, with `invalid_grep_pattern`. Bind after the grep step to keep the
match annotations: a binding made before it snapshots the row without them.

## Hybrid search

`hybridSearchNodes` / `hybridSearchEdges` fuse one vector search and one BM25
search over a label with reciprocal rank fusion (RRF). Each ID scores
`Σ 1 / (rrfK + rank)` over the arms that found it, with 1-based ranks and
`rrfK` 60 unless set.

```ts
import { Expr, HybridTextArm, HybridVectorArm, PropertyInput, PropertyProjection, g, readBatch } from "@helix-db/helix-db";

const docs = readBatch()
  .varAs(
    "docs",
    g()
      .hybridSearchNodes(
        "Doc",
        HybridVectorArm.with("embedding", PropertyInput.param("vector"), 50),
        HybridTextArm.with("body", PropertyInput.param("query"), 50),
        Expr.param("limit"),
        { rrfK: 60 },
      )
      .project([PropertyProjection.renamed("$id", "id"), PropertyProjection.renamed("$rrf_score", "rrf_score")]),
  )
  .returning(["docs"]);
```

- Rows are ordered by `$rrf_score` descending, then `$id` ascending. Every row
  carries `$rrf_score`; `$distance` and `$score` are present only when the
  vector or text arm found the row.
- Each arm's `k` (1 to 800) is its own result count. `limit` must be at most
  the two `k`s summed and cuts only the fused list; a later limit or skip never
  shrinks the arms. Out-of-range counts are rejected, not clamped.
- `HybridVectorArm.of` / `HybridTextArm.of` take literals; `.with` takes
  request parameters or expressions. Pass `tenantValue` in the options when
  both indexes are tenant-scoped by the same property.
- `.hybridSearch(...)` on a node or edge stream ranks only that stream's IDs and
  keeps each ID's first input row (bindings and path). Bind after the hybrid
  step to keep `$rrf_score`.

## Row Bindings

Bindings retain correlated values across multi-hop traversals:

```ts
const query = readBatch()
  .varAs(
    "dependencies",
    g()
      .nWithLabel("Service")
      .bind("service")
      .out("ROUTES_TO")
      .bind("pod")
      .optional(sub().in("CREATES").bind("deployment"))
      .projectDistinctBindings([
        BindingProjection.binding("service", "$id", "service_id"),
        BindingProjection.coalesce(
          [BindingProjection.bindingRef("deployment", "$id"), BindingProjection.bindingRef("pod", "$id")],
          "workload_id",
        ),
      ]),
  )
  .returning(["dependencies"]);
```

Binding projections support stored properties and virtual fields such as
`$id`, `$label`, `$from`, `$to`, `$distance`, and `$score`.

## Numbers and Datetimes

Use `bigint` or `i64(...)` for integers outside JavaScript's safe range.
Query responses preserve those integers as `bigint`.

```ts
g().n(9223372036854775807n);
PropertyValue.i64(9223372036854775807n);
```

Use `stringifyJson` or request `toJsonString()` when values may contain
`bigint`. `DateTime` stores epoch milliseconds and renders parameters as UTC
RFC3339 strings with millisecond precision.

```ts
DateTime.fromMillis(-1).toRfc3339(); // 1969-12-31T23:59:59.999Z
```

## Native graph algorithms

```ts
const selection = new GraphSelection({
  nodeTraversal: g().nWhere(SourcePredicate.hasKey("$id")),
  edgeTraversal: g().eWhere(SourcePredicate.hasKey("$id")),
  direction: "directed",
  allowFullScan: true,
});
const graph = await client.graph(selection);
const scores = await graph.betweennessCentrality({ mode: "auto", exactThrough: 1000, sampleCount: 100, seed: 42 });
```

The load is one normal query. The returned immutable native object runs all
accessors, algorithms, subgraphs, and transforms in Rust without additional
reads. CPU-heavy work therefore runs outside the JavaScript event loop.

## API Reference

The public entry point exports scalar helpers, AST types, traversal builders,
batch builders, query request helpers, graph helpers, and the server/embedded
client. The wire contract follows Rust serde names while TypeScript builders use
camel case.

## Cypher

Clients built from this checkout run one Cypher statement per request over HTTP
or against an embedded database. See the [Cypher guide](https://docs.helix-db.com/database/helix-db/query-guides/cypher)
for the language profile, parameters, lossless values, and transaction behavior.
Native DSL query methods keep their existing contract.

```ts
const result = await client.cypher("MATCH (u:User) WHERE u.age >= $minimumAge RETURN u.name AS name", { minimumAge: 30 }, "adult_users");
// { columns: ["name"], rows: [["Ada"], ...] }

const plan = await client.explainCypher("CREATE (:User {name: $name})", { name: "Ada" });
// plan.effect === "Write"; nothing was written
```

`cypher(query, parameters = {}, queryName?)` sends `POST /v2/cypher` and
resolves to `{ columns, rows }`. `explainCypher(...)` takes the same arguments,
sends `POST /v2/cypher/explain`, and resolves to the planner's
`CypherExplanation` without executing the statement, including modifying
statements. Only `effect` and `operators` are typed; the remaining planner
diagnostics are returned as the server encoded them, with integers outside
JavaScript's safe range as `bigint`. Pass `bigint` for integers
outside JavaScript's safe range; `bigint` and non-finite numbers are sent as
tagged lossless values. Graph IDs and large integers in results stay tagged.

Both methods send the client's API key and database ID. For server request
options, build the request with `requestBuilder()` and finish with `.send()` or
`.explain()`:

```ts
await client.requestBuilder().writerOnly().cypher("CREATE (u:User {name: $name}) RETURN u", { name: "Ada" }).send();
await client.requestBuilder().shouldAwaitDurability(true).cypher("MATCH (u:User) SET u.seen = true").send();
await client.requestBuilder().warmOnly().cypher("MATCH (u:User) RETURN u.name AS name").send();
await client.requestBuilder().writerOnly().cypher("MATCH (u:User) RETURN u").explain();
```

`warmOnly()` applies to reads and `shouldAwaitDurability(...)` to writes.
Explain applies the options as a read. A warm-only Cypher read returns no rows:
Helix Cloud answers it with `204 No Content` after warming, so `send()`
resolves to `{ columns: [], rows: [] }` and the builder's `explain()` resolves
to `undefined`. A standalone local warm read can return its normal payload
instead. `explainCypher(...)` sends no options, so it always resolves to a
`CypherExplanation`. Cypher failures raise `HelixError`; a
query diagnostic carries its lower snake case category, such as `syntax_error`, in
`code` and `{ detail, phase, span }` in `serverDetails`. Embedded clients carry the
three parts in `code` as `category:phase:detail`, such as
`syntax_error:compile:undefined_variable`.

Embedded clients reject server request options with an `InvalidRequest` error,
as for native queries. `explainCypher(...)` needs an embedded package with
Cypher explain support; older packages raise `EmbeddedUnavailable`.

## SQL

SQL statements are translated to Cypher and run the same way. A parameter list
binds each `?` in order; an object binds `:name`, `$name` and `@name`. Mappings
rename tables and join columns. See the [SQL guide](https://docs.helix-db.com/database/helix-db/query-guides/sql).

```ts
const result = await client.sql("SELECT u.name AS name FROM people u WHERE u.age >= ?", [30], { tables: { people: "User" } }, "adults");
// { columns: ["name"], rows: [["Ada"], ...] }

const plan = await client.explainSql("INSERT INTO User (name) VALUES (:name)", { name: "Ada" });
await client.requestBuilder().writerOnly().sql("UPDATE User SET seen = TRUE").send();
```

`sql(query, parameters = [], mappings = {}, queryName?)` sends `POST /v2/sql`
and `explainSql(...)` sends `POST /v2/sql/explain`, with the results, options,
errors and embedded behavior of the Cypher methods. Embedded SQL needs a native
package with SQL support; older packages raise `EmbeddedUnavailable`.
