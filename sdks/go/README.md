# HelixDB Go SDK

Go SDK for building and executing HelixDB server queries. Version `v0.5.0`
ships the operation-tree query builder and HTTP client.

## Install

```sh
go get github.com/helixdb/helix-db/sdks/go@v0.5.0
```

```go
import helix "github.com/helixdb/helix-db/sdks/go"
```

## Query Functions

Write normal Go functions that return `helix.Request`. Set the query name with `ReadQuery` or `WriteQuery`, declare runtime parameters inline, then pass the request to `Client.Exec`.

```go
type UserRow struct {
	ID       int64  `json:"$id"`
	Name     string `json:"name"`
	TenantID string `json:"tenantId"`
}

type FindUsersResponse struct {
	Users []UserRow `json:"users"`
}

func FindUsers(tenantID string, limit int64) helix.Request {
	q := helix.ReadQuery("find_users")

	tenant := q.ParamString("tenant_id", tenantID)
	maxRows := q.ParamI64("limit", limit)

	return q.
		VarAs("users",
			helix.G().
				NWithLabel("User").
				Where(helix.PredEq("tenantId", tenant)).
				Limit(maxRows).
				ValueMap("$id", "name", "tenantId"),
		).
		Returning("users")
}
```

## Execute

```go
client, err := helix.NewClient("http://localhost:6969")
if err != nil {
	return err
}

var out FindUsersResponse
err = client.Exec(ctx, FindUsers("acme", 25), &out)
```

Pass `helix.WarmOnly()` to mark a read for cache warming. Helix Cloud fans the
request out to every eligible backend and returns `204 No Content` after at
least one succeeds, so do not expect a query payload. Combine it with
`helix.WriterOnly()` to warm only the authoritative writer. Warm writes return
`400 Bad Request` before backend execution. A standalone local warm read can
return its normal query payload instead.

```go
err = client.Exec(ctx, FindUsers("acme", 25), nil, helix.WarmOnly())
```

## Writes

```go
type CreateUserResponse struct {
	User []UserRow `json:"user"`
}

func CreateUser(name string, tenantID string) helix.Request {
	q := helix.WriteQuery("create_user")

	nameParam := q.ParamString("name", name)
	tenant := q.ParamString("tenant_id", tenantID)

	return q.
		VarAs("user",
			helix.G().AddN("User", helix.Props{
				helix.Prop("name", nameParam),
				helix.Prop("tenantId", tenant),
			}),
		).
		Returning("user")
}

err = client.Exec(ctx, CreateUser("Alice", "acme"), &created,
	helix.WriterOnly(),
	helix.AwaitDurability(true),
)
```

## Parameters

Parameter helpers insert both runtime values and `parameter_types` metadata:

```go
q := helix.ReadQuery("recent_users")
tenant := q.ParamString("tenant_id", "acme")
createdAfter := q.ParamDateTime("created_after", "2026-01-01T00:00:00.000Z")
limit := q.ParamI64("limit", int64(10))
```

Parameter refs can be used in predicates, property inputs, and bounds.

For low-level request construction, wrap a typed batch with
`NewReadQueryRequest` or `NewWriteQueryRequest`. Typed parameter metadata and
its value are inserted atomically; explicitly untyped requests use
`WithUntypedParameter` instead:

```go
request := helix.NewReadQueryRequest(
	helix.Read().VarAs("users", helix.G().N(helix.AllNodes()).Count()).Returning("users"),
).
	WithQueryName("count_users").
	WithTypedParameter("tenant_id", helix.ParamTypeString(), helix.QueryString("acme"))
```

Direct Go values are serialized as literals in the inline AST. For example,
`helix.SourceEq("id", "foo")` inlines the string `"foo"`; it does not create a
runtime parameter. For request-specific values, declare a `q.Param*` value and
pass the returned ref so stable query shapes can reuse server caches:

```go
id := q.ParamString("id", userID)
helix.G().NWhere(helix.SourceEq("id", id))
```

Always pass explicit names to `Returning(...)` for values you want back. A
zero-arg `Returning()` is supported for intentional empty responses and
serializes as `"returns":[]`.

## Traversal-scoped text search

Use `TextSearchNodesWithin` or `TextSearchEdgesWithin` after building a
candidate traversal. These methods perform exact BM25 ranking over only the
current IDs. Results equal an exhaustive search of the selected tenant
partition, intersected with the unique input IDs, followed by deterministic
top-`k` selection.

BM25 statistics still come from the full tenant partition.

```go
func SearchVisibleDocuments(tenantID, queryText string, limit int64) helix.Request {
	q := helix.ReadQuery("search_visible_documents")
	tenant := q.ParamString("tenant_id", tenantID)
	query := q.ParamString("query", queryText)
	k := q.ParamI64("limit", limit)

	return q.
		VarAs("documents",
			helix.G().
				NWithLabel("Document").
				Where(helix.PredEq("tenantId", tenant)).
				TextSearchNodesWithin("Document", "body", query, k, tenant).
				Project(
					helix.ProjectPropAs("$id", "id"),
					helix.ProjectPropAs("$score", "score"),
					helix.ProjectProp("title"),
				),
		).
		Returning("documents")
}
```

The typed runtime-input forms are `TextSearchNodesWithinWith` and
`TextSearchEdgesWithinWith`. Source-level `TextSearchNodes[With]` and
`TextSearchEdges[With]` remain whole-partition searches.

Restricted results contain unique input IDs, return at most `k`, and order by
`$score` descending then entity ID ascending. The selected input row keeps its
bindings, path, and sack. An empty input returns without opening the text
index. A wrong-kind input or more than 1,000,000 unique candidates is a query
error. For a tenant-scoped index, pass the same tenant partition used to build
the candidate stream.

## Grep

`GrepNodesWithin` and `GrepEdgesWithin` keep the current node or edge rows
whose String property matches a `GrepPattern`, and `PredMatches` (or
`SourceMatches`) filters on the same match without annotating rows.

```go
q := helix.ReadQuery("evidence")
q.ParamString("pattern", `NCT\d{8}`)
request := q.
	VarAs("evidence",
		helix.G().
			TextSearchNodes("Paper", "abstract", "olaparib", 10).
			Out("HAS_PARAGRAPH").
			GrepNodesWithin("Paragraph", "text", helix.GrepRegexParam("pattern")).
			Limit(20).
			Bind("hit").
			ProjectBindings(
				helix.ProjectNamedBinding("hit", "$id", "paragraph"),
				helix.ProjectNamedBinding("hit", "$matches", "matches"),
			),
	).
	Returning("evidence")
```

`GrepLiteral`, `GrepRegex`, `GrepLiteralParam` and `GrepRegexParam` build
patterns, and `.CaseInsensitive()` adds Unicode simple case folding.
Kept rows stay in input order and carry `$match_count` and `$matches` (the
first 16 matches as `{start, end, text}`, with code-point offsets). Rows of
another label, or whose property is missing or not a String, are dropped.
Patterns use Rust regex syntax, search unanchored, and may come from a request
parameter; the server rejects invalid patterns, and patterns that can match the
empty string, with `invalid_grep_pattern`. Bind after the grep step to keep the
match annotations: a binding made before it snapshots the row without them.

## Hybrid search

`HybridSearchNodes` / `HybridSearchEdges` fuse one vector search and one BM25
search over a label with reciprocal rank fusion (RRF). Each ID scores the sum
of `1 / (rrf_k + rank)` over the arms that found it, with 1-based ranks and
`rrf_k` 60 unless `HybridRRFK` sets it.

```go
q := helix.ReadQuery("hybrid_docs")
vector := q.ParamArray("vector", []float64{1, 0, 0}, helix.ParamTypeF64())
query := q.ParamString("query", "graph databases")
request := q.
	VarAs("docs",
		helix.G().
			HybridSearchNodes("Doc",
				helix.VectorArm("embedding", vector, 50),
				helix.TextArm("body", query, 50),
				10,
				helix.HybridRRFK(60),
			).
			Project(
				helix.ProjectPropAs("$id", "id"),
				helix.ProjectPropAs("$rrf_score", "rrf_score"),
			),
	).
	Returning("docs")
```

- Rows are ordered by `$rrf_score` descending, then `$id` ascending. Every row
  carries `$rrf_score`; `$distance` and `$score` are present only when the
  vector or text arm found the row.
- Each arm's `k` (1 to 800) is its own result count. `limit` must be at most
  the two `k`s summed and cuts only the fused list; a later limit or skip never
  shrinks the arms. Out-of-range counts are rejected, not clamped.
- `VectorArm` / `TextArm` take literals (`[]float32` or `[]float64` vectors
  are sent as f32), parameters or expressions. `HybridTenant(value)` scopes
  both arms when both indexes are tenant-scoped by the same property.
- `HybridSearchNodesWithin` / `HybridSearchEdgesWithin` rank only the current
  stream's IDs and keep each ID's first input row (bindings and path). Bind
  after the hybrid step to keep `$rrf_score`.

## Row Bindings

Use `Bind(...)` when a multi-hop traversal needs to keep earlier elements
correlated with later results. Row bindings are row-local: each path keeps its
own named bindings, and `ProjectDistinctBindings(...)` can emit one output row
per projected tuple.

```go
func ServiceWorkloads(tenantID string) helix.Request {
	q := helix.ReadQuery("service_workloads")
	tenant := q.ParamString("tenant_id", tenantID)

	return q.
		VarAs("dependencies",
			helix.G().
				NWithLabel("Service").
				Where(helix.PredEq("tenantId", tenant)).
				Bind("service").
				Out("ROUTES_TO").
				Where(helix.PredEq("tenantId", tenant)).
				Bind("pod").
				In("MANAGES").
				Where(helix.PredEq("tenantId", tenant)).
				Bind("owner").
				Union(
					helix.Sub().
						Where(helix.PredEq("type", "ReplicaSet")).
						In("CREATES").
						Where(helix.PredEq("type", "Deployment")).
						Where(helix.PredEq("tenantId", tenant)).
						Bind("workload"),
					helix.Sub().
						Where(helix.PredIsIn("type", []string{"Deployment", "StatefulSet", "DaemonSet"})).
						Bind("workload"),
				).
				ProjectDistinctBindings(
					helix.ProjectNamedBinding("service", "$id", "service_id"),
					helix.ProjectNamedBinding("workload", "$id", "workload_id"),
				),
		).
		Returning("dependencies")
}
```

Binding projections can read virtual fields such as `$id`, `$label`, `$from`,
`$to`, `$distance`, and `$score` from either the current element or a named
binding. Use `ProjectBindingCoalesce(...)` when optional branches may or may not
create a binding.

## Conflicts And Retries

`Client.Exec` does not retry transaction conflicts automatically. Callers
should retry only when the operation is safe to replay. Remote errors are
returned as `*helix.HelixError` with `StatusCode` and the static `Code`
populated. Use `helix.IsConflict(err)` or `errors.Is(err, helix.ErrConflict)` to
detect a `transaction_conflict`. HTTP 409 also reports conflicts with the
database's state, such as `unique_constraint_violation` (`retryable: false`),
which fail again when resent, so they do not match `ErrConflict`:

The canonical [query error-code reference](../../docs/database/helix-db/query-guides/error-handling.mdx)
documents the complete catalog and migration contract.

```go
func ExecWithConflictRetry(ctx context.Context, client *helix.Client, build func() helix.Request, out any) error {
	for attempt := 0; attempt < 3; attempt++ {
		err := client.Exec(ctx, build(), out)
		if err == nil || !helix.IsConflict(err) || attempt == 2 {
			return err
		}
		time.Sleep(time.Duration(attempt+1) * 50 * time.Millisecond)
	}
	return nil
}
```

## Release scope

Version `v0.5.0` does not distribute the generated native bindings required by
the embedded database or native graph algorithms. A standard module install
returns `ErrNativeBindingsUnavailable` from embedded constructors and
`ErrNativeGraphUnavailable` from `Client.Graph`. Do not enable the
`helixdb_uniffi` build tag unless you separately generate and link compatible
bindings and native libraries.

## Notes

- Go queries post to `/v2/query` through `client.Exec`.
- Stored-query registration and bundle generation are not supported.
- Use `MarshalRequest(req)` only for tests, parity fixtures, or debugging.
- `int64` values serialize as JSON numbers; response decoding uses `json.Decoder.UseNumber()`.
- Datetime parameters serialize as RFC3339 UTC strings with millisecond precision.
- Query JSON cannot represent bytes parameters; bytes remain valid node and edge property values.
- Non-success responses return `*HelixError` with `Kind: ErrorRemote`, `Details`, and `StatusCode`; Cloud warm success is `204 No Content` with no payload.

## Cypher

Clients built from this checkout expose additive Cypher methods for HTTP and
embedded connections. See the [Cypher guide](https://docs.helix-db.com/database/helix-db/query-guides/cypher) for the
language profile, parameters, lossless values, and transaction behavior. Native
DSL query methods keep their existing contract.

`Client.Cypher` posts one statement to `/v2/cypher` and returns its columns and
rows. It sends the statement once and never retries it, so an uncertain
modifying statement is not replayed.

```go
result, err := client.Cypher(ctx, helix.CypherRequest{
	Query:      "MATCH (u:User {tenantId: $tenant}) RETURN u.name AS name",
	Parameters: map[string]any{"tenant": "acme"},
	QueryName:  "user_names",
})
```

`Client.ExplainCypher` posts the same request to `/v2/cypher/explain` and
returns the plan as a `map[string]any` with `effect`, `bindings`, `returns`,
`operators`, `planner`, and `notices`. It does not execute the statement, so
explaining a modifying statement writes nothing.

```go
plan, err := client.ExplainCypher(ctx, helix.CypherRequest{
	Query:      "CREATE (:User {name: $name})",
	Parameters: map[string]any{"name": "Ada"},
})
```

Both methods accept the same options as `Exec`: `helix.WarmOnly()` for reads,
`helix.WriterOnly()`, and `helix.AwaitDurability(bool)` for writes. The server
rejects `AwaitDurability(true)` on explain because explaining never commits.
Both send the API key and the database ID set with `WithDatabaseID`. Helix
Cloud gateways require the database ID on every query route, including both
Cypher routes, and otherwise return `400 tenant_id_required`.

```go
client, err := helix.NewClient(cloudURL,
	helix.WithAPIKey(apiKey),
	helix.WithDatabaseID(databaseID),
)
created, err := client.Cypher(ctx, helix.CypherRequest{Query: "CREATE (:User {name: 'Ada'})"},
	helix.WriterOnly(),
	helix.AwaitDurability(true),
)
```

Responses decode with `json.Decoder.UseNumber()`, so large integers stay exact.
If a warm read returns `204 No Content`, `Cypher` returns an empty
`CypherResponse` and `ExplainCypher` a nil map. A Cypher diagnostic is a
`*HelixError` with `Code` set to its lower snake case category, such as
`syntax_error`, `Details` to its message, and `ServerDetails` to the raw
`{"detail","phase","span"}` JSON. Embedded clients set `Code` to
`category:phase:detail`, such as `syntax_error:compile:undefined_variable`. A
`transaction_conflict` matches `ErrConflict`, as it does for `Exec`.

Embedded clients reject options with `ErrorInvalidRequest`, as `Exec` does.
`ExplainCypher` returns `ErrorEmbeddedUnavailable` when the linked native
bindings predate Cypher explain support.

## SQL

`Client.SQL` translates one SQL statement to Cypher and posts it to `/v2/sql`;
`Client.ExplainSQL` plans it through `/v2/sql/explain`. `Args` bind each `?` in
order and `Parameters` bind `:name`, `$name` and `@name`; set at most one.
`Mappings` renames tables and join columns. Results, options and errors are
those of the Cypher methods. See the [SQL guide](https://docs.helix-db.com/database/helix-db/query-guides/sql).

```go
result, err := client.SQL(ctx, helix.SQLRequest{
	Query:    "SELECT u.name AS name FROM people u WHERE u.age >= ?",
	Args:     []any{30},
	Mappings: helix.SQLMappings{Tables: map[string]string{"people": "User"}},
})
plan, err := client.ExplainSQL(ctx, helix.SQLRequest{
	Query:      "INSERT INTO User (name) VALUES (:name)",
	Parameters: map[string]any{"name": "Ada"},
})
```
