# HelixDB Python SDK

The Python SDK pairs an idiomatic query-builder DSL with synchronous and
asynchronous clients for sending HelixDB queries to `POST /v2/query` or
executing them against an embedded database. The async client uses HTTPX; the
sync API remains unchanged.

## License

The HelixDB Python SDK is licensed under the Apache License 2.0. See
[`LICENSE`](LICENSE) for the complete terms.

```python
from helixdb import Client, Predicate, g, read_batch

query = (
    read_batch()
    .var_as(
        "users",
        g()
        .n_with_label("User")
        .where(Predicate.eq("status", "active"))
        .limit(25)
        .value_map(["$id", "name", "status"]),
    )
    .returning(["users"])
)

request = query.to_query_request()
result = Client("http://localhost:6969").query(request)
```

## Async Client

Reuse one `AsyncClient` so its HTTPX connection pool can serve many requests.
There is no timeout unless you configure one on the client or request.

```python
import asyncio

import httpx

from helixdb import AsyncClient

async def main():
    limits = httpx.Limits(max_connections=20, max_keepalive_connections=10)
    async with AsyncClient(timeout=10.0, limits=limits) as client:
        first, second = await asyncio.gather(
            client.query(request),
            client.execute(request, writer_only=True, timeout=2.0),
        )
        return first, second

results = asyncio.run(main())
```

`AsyncClient`, `AsyncQueryBuilder`, and `AsyncQueryExecutionRequest` are also
exported from the compatibility import path `helix_db`. Builder methods preserve
the synchronous writer, warm, durability, authorization, and response contracts.

HTTP cancellation propagates as `asyncio.CancelledError`; the response stream is
closed and the client remains reusable. For embedded operations, use
`asyncio.timeout(...)` when a cancellation boundary is required. HTTPX
`AsyncBaseTransport` instances can be injected for custom networking or tests;
the client owns and closes an injected transport. Calling `await client.close()`
more than once is safe.

`HelixError.code` preserves the static server or embedded code separately from
the readable `details`. See the canonical
[query error-code reference](../../docs/database/helix-db/query-guides/error-handling.mdx)
for the complete catalog and migration contract.

Warm a read with `client.execute(request, warm_only=True)`. Helix Cloud fans the
ordinary read out to every eligible backend, discards the results, and returns
an empty successful response after at least one target succeeds. Pass
`writer_only=True` as well to warm only the authoritative writer. Warm writes
return an error before backend execution. A standalone local warm read can
return its normal query payload instead.

## Database ID

Helix Cloud gateways require an `x-helix-database-id` header on every query
route, native and Cypher, and reject requests without it with
`tenant_id_required`. Pass `database_id` when you construct a server client, or
set it later with `with_database_id(...)`. Call `with_database_id()` with no
argument to clear it.

```python
from helixdb import AsyncClient, Client

client = Client("https://helix.example.com", api_key=api_key, database_id="db_123")
client.with_database_id("db_456")  # later requests target another database

async_client = AsyncClient.server(
    "https://helix.example.com", api_key=api_key, database_id="db_123"
)
```

Builders and prepared requests keep the database ID that was set when they were
created. Embedded clients ignore it.

The DSL emits the same query JSON AST as the Rust, TypeScript, and Go
SDKs. Python methods use `snake_case`; compatibility aliases such as
`nWithLabel` and `valueMap` are also available for users translating TypeScript
examples directly.

## Query Parameters

```python
from helixdb import Predicate, define_params, g, param, read_batch

params = define_params({
    "tenant_id": param.string(),
    "limit": param.i64(),
})

query = (
    read_batch()
    .var_as(
        "users",
        g()
        .n_with_label("User")
        .where(Predicate.eq("tenantId", params.tenant_id))
        .limit(params.limit)
        .value_map(["$id", "name", "tenantId"]),
    )
    .returning(["users"])
)

body = query.to_query_json(
    params,
    {"tenant_id": "acme", "limit": 10},
    query_name="find_users",
)
```

## Traversal-scoped text search

Use `text_search(...)` after a node or edge traversal to rank only the IDs in
that current stream. This is an exact BM25 prefilter: results equal an
exhaustive search of the selected tenant partition, intersected with the unique
input IDs, followed by deterministic top-`k` selection.

BM25 statistics still come from the full tenant partition.

```python
from helixdb import (
    Predicate,
    PropertyProjection,
    define_params,
    g,
    param,
    read_batch,
)

search_params = define_params({
    "tenant_id": param.string(),
    "query": param.string(),
    "limit": param.i64(),
})

query = (
    read_batch()
    .var_as(
        "documents",
        g()
        .n_with_label("Document")
        .where(Predicate.eq("tenantId", search_params.tenant_id))
        .text_search_with(
            "Document",
            "body",
            search_params.query,
            search_params.limit,
            search_params.tenant_id,
        )
        .project([
            PropertyProjection.renamed("$id", "id"),
            PropertyProjection.renamed("$score", "score"),
            PropertyProjection.new("title"),
        ]),
    )
    .returning(["documents"])
)
```

Use the literal form as
`.text_search("Document", "body", "graph databases", 10, "acme")`.
The same methods work on edge streams. Source-level
`text_search_nodes[_with]` and `text_search_edges[_with]` remain
whole-partition searches.

Restricted results contain unique input IDs, return at most `k`, and order by
`$score` descending then entity ID ascending. The selected input row keeps its
bindings, path, and sack. An empty input returns without opening the text
index. A non-node/edge stream or more than 1,000,000 unique candidates is a
query error. For a tenant-scoped index, pass the same tenant partition used to
build the candidate stream.

## Grep

`grep(label, property, pattern)` keeps the current node or edge rows whose
String property matches a `GrepPattern`, and `Predicate.matches(property,
pattern)` filters on the same match without annotating rows.

```python
from helixdb import BindingProjection, GrepPattern, g, read_batch

evidence = (
    read_batch()
    .var_as(
        "evidence",
        g()
        .text_search_nodes("Paper", "abstract", "olaparib", 10)
        .out("HAS_PARAGRAPH")
        .grep("Paragraph", "text", GrepPattern.regex_param("pattern"))
        .limit(20)
        .bind("hit")
        .project_bindings([
            BindingProjection.binding("hit", "$id", "paragraph"),
            BindingProjection.binding("hit", "$matches", "matches"),
        ]),
    )
    .returning(["evidence"])
)
```

`GrepPattern.literal`, `regex`, `literal_param` and `regex_param` build
patterns, and `.case_insensitive()` adds Unicode simple case folding.
Kept rows stay in input order and carry `$match_count` and `$matches` (the
first 16 matches as `{start, end, text}`, with code-point offsets). Rows of
another label, or whose property is missing or not a String, are dropped.
Patterns use Rust regex syntax, search unanchored, and may come from a request
parameter; the server rejects invalid patterns, and patterns that can match the
empty string, with `invalid_grep_pattern`. Bind after the grep step to keep the
match annotations: a binding made before it snapshots the row without them.

## Hybrid search

`hybrid_search_nodes` / `hybrid_search_edges` fuse one vector search and one
BM25 search over a label with reciprocal rank fusion (RRF). Each ID scores
`sum(1 / (rrf_k + rank))` over the arms that found it, with 1-based ranks and
`rrf_k` 60 unless set.

```python
from helixdb import Expr, HybridTextArm, HybridVectorArm, PropertyInput, Projection, g, read_batch

docs = (
    read_batch()
    .var_as(
        "docs",
        g()
        .hybrid_search_nodes(
            "Doc",
            HybridVectorArm.with_("embedding", PropertyInput.param("vector"), 50),
            HybridTextArm.with_("body", PropertyInput.param("query"), 50),
            Expr.param("limit"),
            rrf_k=60,
        )
        .project([
            Projection.property("$id", "id"),
            Projection.property("$rrf_score", "rrf_score"),
        ]),
    )
    .returning(["docs"])
)
```

- Rows are ordered by `$rrf_score` descending, then `$id` ascending. Every row
  carries `$rrf_score`; `$distance` and `$score` are present only when the
  vector or text arm found the row.
- Each arm's `k` (1 to 800) is its own result count. `limit` must be at most
  the two `k`s summed and cuts only the fused list; a later limit or skip never
  shrinks the arms. Out-of-range counts are rejected, not clamped.
- `HybridVectorArm.of` / `HybridTextArm.of` take literals; `.with_` takes
  request parameters or expressions. Pass `tenant_value=` when both indexes are
  tenant-scoped by the same property.
- `.hybrid_search(...)` on a node or edge stream ranks only that stream's IDs
  and keeps each ID's first input row (bindings and path). Bind after the
  hybrid step to keep `$rrf_score`. camelCase aliases (`hybridSearchNodes`,
  `hybridSearchEdges`, `hybridSearch`) are also available.

## Row Bindings

Use `bind(...)` when a multi-hop traversal needs to keep earlier elements
correlated with later results. `project_distinct_bindings(...)` emits one row
per projected tuple.

```python
from helixdb import BindingProjection, g, read_batch, sub

query = (
    read_batch()
    .var_as(
        "workloads",
        g()
        .n_with_label("Service")
        .bind("service")
        .optional(sub().in_("CREATES").bind("deployment"))
        .union([sub().in_("MANAGES").bind("owner"), sub().out("ROUTES_TO").bind("workload")])
        .project_distinct_bindings([
            BindingProjection.binding("service", "$id", "service_id"),
            BindingProjection.coalesce(
                [
                    BindingProjection.binding_ref("deployment", "$id"),
                    BindingProjection.binding_ref("owner", "$id"),
                    BindingProjection.binding_ref("workload", "$id"),
                ],
                "workload_id",
            ),
        ]),
    )
    .returning(["workloads"])
)
```

## Embedded Client

Install the SDK and matching native runtime:

```sh
python -m pip install helix-db helix-db-embedded
```

```python
from helixdb import Client, InMemory

client = Client.embedded(InMemory("app"))
try:
    response = client.query(request)
finally:
    client.close()
```

Cache profiles are fixed when the handle opens. Vector-memory-only mode
disables SlateDB and object-store caches, not canonical persistence.

```python
from helixdb import EmbeddedCacheConfig, VectorMemoryOnly

client = Client.embedded(
    InMemory("app"),
    cache=EmbeddedCacheConfig(256 * 1024 * 1024, VectorMemoryOnly()),
)
```

`Client.embedded_reader(...)` opens an existing disk or object-storage database
read-only. Stored routes and query bundles are not supported.

The async client awaits native UniFFI operations directly and supports the same
writer, reader, memory, disk, object-storage, and cache configurations.

```python
from helixdb import AsyncClient, Disk, InMemory

async def embedded_query(request):
    writer = await AsyncClient.embedded(InMemory("app"))
    async with writer:
        return await writer.query(request)

async def read_checkpoint(request):
    reader = await AsyncClient.embedded_reader(Disk("./data", "app"))
    async with reader:
        return await reader.query(request)
```

Concurrent `asyncio.gather(...)` calls are passed to the native runtime without
a synchronous wrapper. Native graph loading remains available only on `Client`.

## Native graph algorithms

```python
from helixdb import Client, SourcePredicate, g
from helixdb.graph import BetweennessOptions, GraphSelection

client = Client()
selection = GraphSelection(
    node_traversal=g().n_where(SourcePredicate.has_key("$id")),
    edge_traversal=g().e_where(SourcePredicate.has_key("$id")),
    direction="directed",
    allow_full_scan=True,
)
graph = client.graph(selection)
scores = graph.betweenness_centrality(BetweennessOptions.graphify_default())
```

The returned object retains the immutable Rust topology. Every accessor and
algorithm runs locally without another Helix read. Native wheels are required
for this graph API and embedded mode; server clients do not require the native
runtime.

Run the SDK tests from the repository root:

```sh
python -m pip install -e './sdks/python[dev]'
python -c 'import doctest, helixdb.async_client as module; raise SystemExit(doctest.testmod(module).failed)'
python -m unittest discover -s sdks/python/tests
```

## Cypher

Clients built from this checkout expose additive Cypher methods for HTTP and
embedded connections. `cypher(...)` executes one statement through
`POST /v2/cypher`. `explain_cypher(...)` plans the same request through
`POST /v2/cypher/explain` without executing it and returns the explain object.

```python
from helixdb import Client

client = Client(api_key=api_key, database_id="db_123")
rows = client.cypher(
    "MATCH (p:Person) WHERE p.age >= $age RETURN p.name AS name",
    {"age": 30},
    query_name="adults",
)
plan = client.explain_cypher(
    "MATCH (p:Person) WHERE p.age >= $age RETURN p.name AS name",
    {"age": 30},
)
client.cypher(
    "CREATE (:Person {name: $name})",
    {"name": "Ada"},
    writer_only=True,
    await_durability=True,
)
```

Both methods accept the routing options that `execute` accepts: `writer_only`,
`warm_only` (reads only), and `await_durability` (writes only). Helix Cloud
answers a successful warm request with `204 No Content`; `cypher` then returns
`{"columns": [], "rows": []}` and `explain_cypher` returns `None`. `timeout`
defaults to 30 seconds on `Client` and to the client timeout on `AsyncClient`,
whose methods have the same signatures and are awaited.

Embedded clients reject routing options with an `InvalidRequest` error.
Embedded explain needs native bindings that expose `explain_cypher_json`. Older
builds raise `HelixError` with kind `EmbeddedUnavailable`.

See the [Cypher guide](https://docs.helix-db.com/database/helix-db/query-guides/cypher) for the language profile,
parameters, lossless values, and transaction behavior. Native DSL query methods
keep their existing contract.

## SQL

`sql(...)` translates one SQL statement to Cypher and runs it through
`POST /v2/sql`; `explain_sql(...)` plans it through `POST /v2/sql/explain`. A
list or tuple of parameters binds each `?` in order; a dictionary binds `:name`,
`$name` and `@name`. `mappings` renames tables and join columns.

```python
rows = client.sql(
    "SELECT u.name AS name FROM people u WHERE u.age >= ?",
    [30],
    mappings={"tables": {"people": "User"}},
    query_name="adults",
)
plan = client.explain_sql("INSERT INTO User (name) VALUES (:name)", {"name": "Ada"})
```

Both take the routing options, `timeout`, and embedded behavior of the Cypher
methods. See the [SQL guide](https://docs.helix-db.com/database/helix-db/query-guides/sql).
