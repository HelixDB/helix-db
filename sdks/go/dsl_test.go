package helix

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

type findUsersResponse struct {
	Users []struct {
		ID   json.Number `json:"$id"`
		Name string      `json:"name"`
	} `json:"users"`
}

func findUsers(tenantID string, limit int64) Request {
	q := ReadQuery("find_users")
	tenant := q.ParamString("tenant_id", tenantID)
	maxRows := q.ParamI64("limit", limit)
	return q.VarAs("users", G().NWithLabel("User").Where(PredEq("tenantId", tenant)).Limit(maxRows).ValueMap("$id", "name", "tenantId")).Returning("users")
}

func TestQueryRequestJSON(t *testing.T) {
	body, err := MarshalRequest(findUsers("acme", 25))
	if err != nil {
		t.Fatal(err)
	}
	var payload map[string]json.RawMessage
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatal(err)
	}
	var query map[string]json.RawMessage
	if err := json.Unmarshal(payload["query"], &query); err != nil {
		t.Fatal(err)
	}
	if _, ok := query["read"]; !ok {
		t.Fatalf("read request should tag query payload as read: %s", body)
	}
	if _, ok := query["write"]; ok {
		t.Fatalf("read request should not include write payload: %s", body)
	}
	jsonText := string(body)
	for _, want := range []string{`"request_type":"read"`, `"query_name":"find_users"`, `"tenant_id":"acme"`, `"limit":25`, `"parameter_types":{"limit":"i64","tenant_id":"string"}`} {
		if !strings.Contains(jsonText, want) {
			t.Fatalf("request JSON missing %s in %s", want, jsonText)
		}
	}

	writeBody, err := MarshalRequest(
		WriteQuery("create_user").
			VarAs("created", G().AddN("User", Props{Prop("name", "Alice")})).
			Returning("created"),
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(writeBody, &payload); err != nil {
		t.Fatal(err)
	}
	query = map[string]json.RawMessage{}
	if err := json.Unmarshal(payload["query"], &query); err != nil {
		t.Fatal(err)
	}
	if _, ok := query["write"]; !ok {
		t.Fatalf("write request should tag query payload as write: %s", writeBody)
	}
	if _, ok := query["read"]; ok {
		t.Fatalf("write request should not include read payload: %s", writeBody)
	}
}

func TestTraversalScopedVectorSearchJSON(t *testing.T) {
	body, err := json.Marshal(Read().VarAs(
		"hits",
		G().NWithLabel("Doc").VectorSearchNodesWithin("Doc", "embedding", []float32{1, 0, 0}, 5),
	))
	if err != nil {
		t.Fatal(err)
	}
	jsonText := string(body)
	for _, want := range []string{
		`"vector_search_nodes_within"`,
		`"input":{"nodes_where"`,
		`"query_vector":{"value":{"f32_array":[1,0,0]}}`,
		`"k":{"literal":5}`,
	} {
		if !strings.Contains(jsonText, want) {
			t.Fatalf("restricted vector JSON missing %s in %s", want, jsonText)
		}
	}
}

func TestTraversalScopedTextSearchJSON(t *testing.T) {
	tenant := ParamInput("tenant")
	body, err := json.Marshal(Read().
		VarAs("nodes", G().NWithLabel("Doc").TextSearchNodesWithin("Doc", "body", "graph", 5)).
		VarAs("edges", G().E(AllEdges()).TextSearchEdgesWithinWith("MENTIONS", "body", ParamInput("query"), BoundExpr(ExprParam("limit")), &tenant)))
	if err != nil {
		t.Fatal(err)
	}
	jsonText := string(body)
	for _, want := range []string{
		`"text_search_nodes_within"`,
		`"input":{"nodes_where"`,
		`"query_text":{"value":{"string":"graph"}}`,
		`"text_search_edges_within"`,
		`"query_text":{"expr":{"param":"query"}}`,
		`"k":{"expr":{"param":"limit"}}`,
		`"tenant_value":{"expr":{"param":"tenant"}}`,
	} {
		if !strings.Contains(jsonText, want) {
			t.Fatalf("restricted text JSON missing %s in %s", want, jsonText)
		}
	}
}

func TestGrepStepsAndMatchesPredicateJSON(t *testing.T) {
	cases := []struct {
		name  string
		value any
		want  string
	}{
		{
			"node grep",
			G().N(NodeIDs(1, 2)).GrepNodesWithin("Paragraph", "text", GrepRegex(`NCT\d{8}`)),
			`{"root":{"grep_nodes_within":{"input":{"nodes":{"reference":{"ids":[1,2]}}},"label":"Paragraph","pattern":{"regex":{"case_insensitive":false,"text":{"value":{"string":"NCT\\d{8}"}}}},"property":"text"}}}`,
		},
		{
			"edge grep",
			G().E(EdgeIDs(7)).GrepEdgesWithin("CITES", "note", GrepLiteralParam("p").CaseInsensitive()),
			`{"root":{"grep_edges_within":{"input":{"edges":{"reference":{"ids":[7]}}},"label":"CITES","pattern":{"literal":{"case_insensitive":true,"text":{"expr":{"param":"p"}}}},"property":"note"}}}`,
		},
		{"literal", GrepLiteral("a.b"), `{"literal":{"case_insensitive":false,"text":{"value":{"string":"a.b"}}}}`},
		{"regex param", GrepRegexParam("p"), `{"regex":{"case_insensitive":false,"text":{"expr":{"param":"p"}}}}`},
		{
			"matches",
			PredMatches("text", GrepLiteralParam("p").CaseInsensitive()),
			`{"matches":{"pattern":{"literal":{"case_insensitive":true,"text":{"expr":{"param":"p"}}}},"value":{"property":"text"}}}`,
		},
		{
			"source matches",
			SourceMatches("text", GrepRegex(`rs\d+`)),
			`{"matches":{"pattern":{"regex":{"case_insensitive":false,"text":{"value":{"string":"rs\\d+"}}}},"value":{"property":"text"}}}`,
		},
	}
	for _, tc := range cases {
		body, err := json.Marshal(tc.value)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if string(body) != tc.want {
			t.Fatalf("%s JSON:\nwant %s\n got %s", tc.name, tc.want, body)
		}
	}
}

func TestHybridSearchStepsJSON(t *testing.T) {
	vector := VectorArm("embedding", []float64{1, 0.5}, 50)
	text := TextArm("body", "graph", 40)
	cases := []struct {
		name  string
		value *Traversal
		want  string
	}{
		{
			"source nodes with defaults",
			G().HybridSearchNodes("Doc", vector, text, 10),
			`{"root":{"hybrid_search_nodes":{"label":"Doc","limit":{"literal":10},"rrf_k":60,"text":{"k":{"literal":40},"property":"body","query_text":{"value":{"string":"graph"}}},"vector":{"k":{"literal":50},"property":"embedding","query_vector":{"value":{"f32_array":[1,0.5]}}}}}}`,
		},
		{
			"source edges with options",
			G().HybridSearchEdges(
				"MENTIONS",
				VectorArm("embedding", ParamInput("vector"), ExprParam("k")),
				TextArm("body", ExprParam("query"), BoundLiteral(3)),
				ExprParam("limit"),
				HybridRRFK(10),
				HybridTenant(ParamInput("tenant")),
			),
			`{"root":{"hybrid_search_edges":{"label":"MENTIONS","limit":{"expr":{"param":"limit"}},"rrf_k":10,"tenant_value":{"expr":{"param":"tenant"}},"text":{"k":{"literal":3},"property":"body","query_text":{"expr":{"param":"query"}}},"vector":{"k":{"expr":{"param":"k"}},"property":"embedding","query_vector":{"expr":{"param":"vector"}}}}}}`,
		},
		{
			"within nodes with literal tenant",
			G().NWithLabel("Doc").HybridSearchNodesWithin("Doc", VectorArm("embedding", []float32{1}, 1), TextArm("body", "x", 1), 1, HybridTenant("acme")),
			`{"root":{"hybrid_search_nodes_within":{"input":{"nodes_where":{"predicate":{"eq":{"left":{"property":"$label"},"right":{"constant":{"string":"Doc"}}}}}},"label":"Doc","limit":{"literal":1},"rrf_k":60,"tenant_value":{"value":{"string":"acme"}},"text":{"k":{"literal":1},"property":"body","query_text":{"value":{"string":"x"}}},"vector":{"k":{"literal":1},"property":"embedding","query_vector":{"value":{"f32_array":[1]}}}}}}`,
		},
		{
			"within edges with nil tenant",
			G().E(EdgeIDs(7)).HybridSearchEdgesWithin("CITES", VectorArm("embedding", []float32{0, 1}, 2), TextArm("note", "x", 2), 3, HybridTenant(nil), HybridRRFK(1)),
			`{"root":{"hybrid_search_edges_within":{"input":{"edges":{"reference":{"ids":[7]}}},"label":"CITES","limit":{"literal":3},"rrf_k":1,"text":{"k":{"literal":2},"property":"note","query_text":{"value":{"string":"x"}}},"vector":{"k":{"literal":2},"property":"embedding","query_vector":{"value":{"f32_array":[0,1]}}}}}}`,
		},
	}
	for _, tc := range cases {
		body, err := json.Marshal(tc.value)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if string(body) != tc.want {
			t.Fatalf("%s JSON:\nwant %s\n got %s", tc.name, tc.want, body)
		}
	}

	arm, err := json.Marshal(vector)
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"property":"embedding","query_vector":{"value":{"f32_array":[1,0.5]}},"k":{"literal":50}}`; string(arm) != want {
		t.Fatalf("vector arm JSON:\nwant %s\n got %s", want, arm)
	}
	arm, err = json.Marshal(TextArm("body", ParamInput("query"), ExprParam("k")))
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"property":"body","query_text":{"expr":{"param":"query"}},"k":{"expr":{"param":"k"}}}`; string(arm) != want {
		t.Fatalf("text arm JSON:\nwant %s\n got %s", want, arm)
	}
}

func TestVectorIndexSpecRequiresDimensionAndMetric(t *testing.T) {
	spec := NodeVectorIndex("Doc", "embedding", 3, VectorDistanceCosine, "tenant_id")
	body, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"node_vector":{"dimension":3,"label":"Doc","metric":"cosine","property":"embedding","tenant_property":"tenant_id"}}`
	if string(body) != want {
		t.Fatalf("unexpected vector index JSON:\nwant %s\n got %s", want, body)
	}

	for name, build := range map[string]func(){
		"zero dimension": func() { NodeVectorIndex("Doc", "embedding", 0, VectorDistanceCosine) },
		"invalid metric": func() { NodeVectorIndex("Doc", "embedding", 3, VectorDistanceMetric("invalid")) },
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("expected vector index construction to panic")
				}
			}()
			build()
		})
	}
}

func TestEdgeEndpointProjectionJSON(t *testing.T) {
	req := ReadQuery("list_relationships_by_type").
		VarAs("relationships", G().EWithLabel("DESCRIBES").Project(
			ProjectFromEndpoint("resource_id", "from_id"),
			ProjectToEndpoint("resource_id", "to_id"),
			ProjectPropAs("$id", "edge_id"),
		)).
		Returning("relationships")
	body, err := MarshalRequest(req)
	if err != nil {
		t.Fatal(err)
	}
	jsonText := string(body)
	for _, want := range []string{
		`"source":"$from.resource_id","alias":"from_id"`,
		`"source":"$to.resource_id","alias":"to_id"`,
		`"source":"$id","alias":"edge_id"`,
	} {
		if !strings.Contains(jsonText, want) {
			t.Fatalf("request JSON missing %s in %s", want, jsonText)
		}
	}
}

func TestRowBindingProjectionJSON(t *testing.T) {
	req := ReadQuery("service_workloads").
		VarAs("workloads", G().NWithLabel("Service").Bind("service").Out("ROUTES_TO").Bind("pod").Optional(Sub().In("CREATES").Bind("deployment")).Union(
			Sub().In("MANAGES").Bind("owner"),
			Sub().Out("ROUTES_TO").Bind("workload"),
		).ProjectDistinctBindings(
			ProjectNamedBinding("service", "$id", "service_id"),
			ProjectCurrentBinding("$id", "current_id"),
			ProjectNamedBinding("missing_binding", "externalId", "missing_external_id"),
			ProjectBindingCoalesce([]BindingValueRef{
				NamedBindingValue("deployment", "$id"),
				NamedBindingValue("owner", "$id"),
				NamedBindingValue("workload", "$id"),
			}, "workload_id"),
		)).
		Returning("workloads")
	body, err := MarshalRequest(req)
	if err != nil {
		t.Fatal(err)
	}
	jsonText := string(body)
	for _, want := range []string{
		`"bind":`,
		`"name":"service"`,
		`"name":"deployment"`,
		`"project_bindings":`,
		`"binding":"service"`,
		`"target":"current"`,
		`"coalesce":`,
		`"distinct":true`,
	} {
		if !strings.Contains(jsonText, want) {
			t.Fatalf("request JSON missing %s in %s", want, jsonText)
		}
	}
}

func TestShortestPathJSON(t *testing.T) {
	req := ReadQuery("path").
		VarAs("path", G().ShortestPath(NodeID(1), NodeParam("target"), 5, ShortestPathOptions{
			Label:     "FOLLOWS",
			Direction: ShortestPathBoth,
		})).
		Returning("path")
	body, err := MarshalRequest(req)
	if err != nil {
		t.Fatal(err)
	}
	jsonText := string(body)
	for _, want := range []string{
		`"shortest_path":`,
		`"source":{"ids":[1]}`,
		`"target":{"param":"target"}`,
		`"label":"FOLLOWS"`,
		`"direction":"both"`,
		`"max_depth":5`,
	} {
		if !strings.Contains(jsonText, want) {
			t.Fatalf("request JSON missing %s in %s", want, jsonText)
		}
	}
}

func TestBindRejectsEmptyName(t *testing.T) {
	if err := G().NWithLabel("Service").Bind("").ProjectBindings(ProjectCurrentBinding("$id", "id")).Validate(); err == nil {
		t.Fatal("expected empty binding name to fail validation")
	}
}

func TestReadQueryRejectsWriteTraversal(t *testing.T) {
	req := ReadQuery("bad").VarAs("created", G().AddN("User", Props{Prop("name", "Alice")})).Returning("created")
	if err := req.Validate(); err == nil {
		t.Fatal("expected read query to reject write traversal")
	}
}

func TestForEachParamKeepsBodyErrors(t *testing.T) {
	writeInRead := Read().VarAs("created", G().AddN("User", Props{Prop("name", "Ada")}))
	if err := Read().ForEachParam("rows", writeInRead).Validate(); !errors.Is(err, ErrWriteTraversalInReadBatch) {
		t.Fatalf("read batch: got %v, want ErrWriteTraversalInReadBatch", err)
	}
	if err := ReadQuery("q").ForEachParam("rows", writeInRead).Returning().Validate(); !errors.Is(err, ErrWriteTraversalInReadBatch) {
		t.Fatalf("read query: got %v, want ErrWriteTraversalInReadBatch", err)
	}

	var missing *Traversal
	partial := Write().VarAs("a", G().AddN("A", Props{Prop("k", 1)})).VarAs("b", missing)
	if err := Write().ForEachParam("rows", partial).Validate(); err == nil {
		t.Fatal("write batch: a nil traversal in the body must not be dropped silently")
	}
	if body, err := MarshalRequest(WriteQuery("q").ForEachParam("rows", partial).Returning()); err == nil {
		t.Fatalf("write query: a nil traversal in the body must not be dropped silently: %s", body)
	}
}

func TestAddWithNilPropsSendsEmptyProperties(t *testing.T) {
	for name, traversal := range map[string]*Traversal{
		"AddN": G().AddN("Marker", nil),
		"AddE": G().N(NodeID(1)).AddE("KNOWS", NodeID(2), nil),
	} {
		body, err := MarshalRequest(WriteQuery("add").VarAs("x", traversal).Returning("x"))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if !strings.Contains(string(body), `"properties":[]`) {
			t.Fatalf("%s with nil props must send an empty properties list: %s", name, body)
		}
	}
}

func TestReturningEmptySerializesSequence(t *testing.T) {
	req := ReadQuery("warm_users").VarAs("users", G().NWithLabel("User").Count()).Returning()
	body, err := MarshalRequest(req)
	if err != nil {
		t.Fatal(err)
	}
	jsonText := string(body)
	if !strings.Contains(jsonText, `"returns":[]`) {
		t.Fatalf("request JSON should serialize empty returns as []: %s", jsonText)
	}
	if strings.Contains(jsonText, `"returns":null`) {
		t.Fatalf("request JSON should not serialize empty returns as null: %s", jsonText)
	}
}

func TestTextAnalyzerKindJSON(t *testing.T) {
	for _, tc := range []struct {
		name string
		spec IndexSpec
		want string
	}{
		{
			name: "node default omitted",
			spec: NodeTextIndex("Doc", "body"),
			want: `{"node_text":{"label":"Doc","property":"body"}}`,
		},
		{
			name: "node explicit standard omitted",
			spec: NodeTextIndexWithAnalyzer("Doc", "body", TextAnalyzerStandard),
			want: `{"node_text":{"label":"Doc","property":"body"}}`,
		},
		{
			name: "node stem en with tenant",
			spec: NodeTextIndexWithAnalyzer("Doc", "body", TextAnalyzerStandardStemEn, "tenant"),
			want: `{"node_text":{"analyzer":"standard_stem_en","label":"Doc","property":"body","tenant_property":"tenant"}}`,
		},
		{
			name: "edge whitespace lowercase",
			spec: EdgeTextIndexWithAnalyzer("REFS", "code", TextAnalyzerWhitespaceLowercase),
			want: `{"edge_text":{"analyzer":"whitespace_lowercase","label":"REFS","property":"code"}}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body, err := json.Marshal(tc.spec)
			if err != nil {
				t.Fatal(err)
			}
			if string(body) != tc.want {
				t.Fatalf("unexpected JSON: %s", body)
			}
		})
	}
}

func TestRangeIndexDirectionJSON(t *testing.T) {
	for _, tc := range []struct {
		name string
		spec IndexSpec
		want string
	}{
		{
			name: "node asc",
			spec: NodeRangeIndex("User", "age"),
			want: `{"node_range":{"direction":"asc","label":"User","property":"age"}}`,
		},
		{
			name: "node explicit asc",
			spec: NodeRangeIndexWithDirection("User", "age", RangeIndexAsc),
			want: `{"node_range":{"direction":"asc","label":"User","property":"age"}}`,
		},
		{
			name: "node desc",
			spec: NodeRangeDescIndex("User", "age"),
			want: `{"node_range":{"direction":"desc","label":"User","property":"age"}}`,
		},
		{
			name: "edge desc",
			spec: EdgeRangeDescIndex("FOLLOWS", "weight"),
			want: `{"edge_range":{"direction":"desc","label":"FOLLOWS","property":"weight"}}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body, err := json.Marshal(tc.spec)
			if err != nil {
				t.Fatal(err)
			}
			if string(body) != tc.want {
				t.Fatalf("unexpected JSON: %s", body)
			}
		})
	}
}

func TestEqualityIndexUniqueJSON(t *testing.T) {
	for _, tc := range []struct {
		name string
		spec IndexSpec
		want string
	}{
		{
			name: "node",
			spec: NodeEqualityIndex("User", "email"),
			want: `{"node_equality":{"label":"User","property":"email","unique":false}}`,
		},
		{
			name: "node unique",
			spec: NodeUniqueEqualityIndex("User", "email"),
			want: `{"node_equality":{"label":"User","property":"email","unique":true}}`,
		},
		{
			name: "edge",
			spec: EdgeEqualityIndex("PAID", "eventId"),
			want: `{"edge_equality":{"label":"PAID","property":"eventId"}}`,
		},
		{
			name: "edge unique",
			spec: EdgeUniqueEqualityIndex("PAID", "eventId"),
			want: `{"edge_unique_equality":{"label":"PAID","property":"eventId"}}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body, err := json.Marshal(tc.spec)
			if err != nil {
				t.Fatal(err)
			}
			if string(body) != tc.want {
				t.Fatalf("unexpected JSON: %s", body)
			}
		})
	}
}

func TestPublicQueryRequestSurface(t *testing.T) {
	emptyBatchJSON, err := json.Marshal(Read())
	if err != nil {
		t.Fatal(err)
	}
	if string(emptyBatchJSON) != `{"entries":[],"returns":[]}` {
		t.Fatalf("empty batch must use canonical empty arrays: %s", emptyBatchJSON)
	}
	elseExpr := ExprVal("disabled")
	batch := Read().
		VarAs("users", G().N(AllNodes()).Project(
			ProjectExpr("status", ExprCase(
				[]WhenThen{{When: PredEq("active", true), Then: ExprVal("enabled")}},
				&elseExpr,
			)),
		)).
		Returning("users")
	request := NewReadQueryRequest(batch).
		WithQueryName("read_users").
		WithTypedParameter("tenant", ParamTypeString(), QueryString("acme"))
	if request.RequestType() != RequestTypeRead {
		t.Fatalf("unexpected request type %q", request.RequestType())
	}
	request.ClearQueryName()
	request.SetQueryName("read_users")
	body, err := MarshalRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		`"request_type":"read"`,
		`"query_name":"read_users"`,
		`"query":{"read":`,
		`"case":{"else_expr":{"constant":{"string":"disabled"}}`,
	} {
		if !strings.Contains(string(body), want) {
			t.Fatalf("request JSON missing %s in %s", want, body)
		}
	}
	batchJSON, err := json.Marshal(ReadBatchQuery(batch))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(string(batchJSON), `{"read":`) {
		t.Fatalf("batch query should use the canonical read tag: %s", batchJSON)
	}
	writeRequest := NewWriteQueryRequest(Write().Returning()).WithQueryName("write_empty")
	writeJSON, err := MarshalRequest(writeRequest)
	if err != nil {
		t.Fatal(err)
	}
	if writeRequest.RequestType() != RequestTypeWrite || !strings.Contains(string(writeJSON), `"query":{"write":`) {
		t.Fatalf("write request should preserve its typed batch variant: %s", writeJSON)
	}
	if _, err := json.Marshal(ReadBatchQuery(nil)); err == nil {
		t.Fatal("expected nil read batch to fail")
	}
	if _, err := json.Marshal(WriteBatchQuery(nil)); err == nil {
		t.Fatal("expected nil write batch to fail")
	}
	if _, err := json.Marshal(BatchCondition{}); err == nil {
		t.Fatal("expected zero-value batch condition to fail")
	}
	for _, input := range []string{
		`"unknown"`,
		`{}`,
		`{"var_min_size":["users"]}`,
		`{"var_min_size":["users",-1]}`,
	} {
		var condition BatchCondition
		if err := json.Unmarshal([]byte(input), &condition); err == nil {
			t.Fatalf("expected malformed batch condition to fail: %s", input)
		}
	}
	defer func() {
		if recover() == nil {
			t.Fatal("expected negative minimum size construction to panic")
		}
	}()
	VarMinSize("users", -1)
}

func TestBoundLiteralValidatesNonNegative(t *testing.T) {
	bound := BoundLiteral(10)
	payload, err := json.Marshal(bound)
	if err != nil {
		t.Fatalf("unexpected json marshal error: %v", err)
	}
	if string(payload) != `{"literal":10}` {
		t.Fatalf("expected {\"literal\":10}, got %s", string(payload))
	}

	defer func() {
		if recover() == nil {
			t.Fatal("expected negative bound literal construction to panic")
		}
	}()
	BoundLiteral(-1)
}

func TestQueryParamTypesCoverEveryValidAndInvalidState(t *testing.T) {
	valid := []QueryParamType{
		{},
		ParamTypeBool(),
		ParamTypeI64(),
		ParamTypeF64(),
		ParamTypeF32(),
		ParamTypeString(),
		ParamTypeDateTime(),
		ParamTypeBytes(),
		ParamTypeValue(),
		ParamTypeObject(),
		ParamTypeArray(ParamTypeArray(ParamTypeString())),
		ParamTypeArray(ParamTypeObjectFields(map[string]QueryParamType{
			"at":    ParamTypeDateTime(),
			"audit": ParamTypeObjectFields(map[string]QueryParamType{"seen": ParamTypeDateTime()}),
		})),
		ParamTypeNullable(ParamTypeDateTime()),
		ParamTypeArray(ParamTypeObjectFields(map[string]QueryParamType{"at": ParamTypeNullable(ParamTypeDateTime())})),
	}
	for _, parameterType := range valid {
		body, err := json.Marshal(parameterType)
		if err != nil {
			t.Fatalf("valid parameter type %#v failed to marshal: %v", parameterType, err)
		}
		var decoded QueryParamType
		if err := json.Unmarshal(body, &decoded); err != nil {
			t.Fatalf("valid parameter type %s failed to unmarshal: %v", body, err)
		}
		if err := decoded.Validate(); err != nil {
			t.Fatalf("round-tripped parameter type %#v is invalid: %v", decoded, err)
		}
		reencoded, err := json.Marshal(decoded)
		if err != nil {
			t.Fatalf("round-tripped parameter type %#v failed to marshal: %v", decoded, err)
		}
		if string(reencoded) != string(body) {
			t.Fatalf("parameter type changed across round trip: before=%s after=%s", body, reencoded)
		}
	}

	scalarInner := ParamTypeString()
	oneField := map[string]QueryParamType{"a": ParamTypeI64()}
	invalid := []QueryParamType{
		{kind: paramKindNullable},
		ParamTypeNullable(QueryParamType{kind: ParamKind(255)}),
		{kind: paramKindNullable, inner: &scalarInner, fields: &oneField},
		{kind: paramKindBool, inner: &scalarInner},
		{kind: paramKindArray},
		{kind: ParamKind(255)},
		ParamTypeArray(QueryParamType{kind: ParamKind(255)}),
		ParamTypeObjectFields(nil),
		ParamTypeObjectFields(map[string]QueryParamType{}),
		ParamTypeObjectFields(map[string]QueryParamType{"bad": {kind: paramKindArray}}),
		{kind: paramKindRecord},
		{kind: paramKindRecord, fields: &oneField, inner: &scalarInner},
		{kind: paramKindString, fields: &oneField},
	}
	for _, parameterType := range invalid {
		if err := parameterType.Validate(); err == nil {
			t.Fatalf("invalid parameter type unexpectedly validated: %#v", parameterType)
		}
		if _, err := json.Marshal(parameterType); err == nil {
			t.Fatalf("invalid parameter type unexpectedly marshaled: %#v", parameterType)
		}
	}

	for _, input := range []string{
		`"future"`,
		`{}`,
		`{"array":null}`,
		`{"array":"future"}`,
		`{"future":"i64"}`,
		`[]`,
		`{`,
		`{"object":{}}`,
		`{"object":"i64"}`,
		`{"object":{"a":"i64","a":"i64"}}`,
		`{"object":{"a":"future"}}`,
		`{"object":{"a":"i64"},"array":"i64"}`,
		`{"nullable":null}`,
		`{"nullable":"future"}`,
		`{"nullable":"i64","array":"i64"}`,
	} {
		var parameterType QueryParamType
		if err := json.Unmarshal([]byte(input), &parameterType); err == nil {
			t.Fatalf("malformed parameter type unexpectedly decoded: %s", input)
		}
	}
}

func TestAtomicTypedAndExplicitUntypedParameterStates(t *testing.T) {
	request := NewReadQueryRequest(Read())
	valid := []struct {
		name  string
		kind  QueryParamType
		value QueryValue
	}{
		{"flag", ParamTypeBool(), QueryBool(true)},
		{"count", ParamTypeI64(), QueryI64(3)},
		{"f64", ParamTypeF64(), QueryF64(1.25)},
		{"f32", ParamTypeF32(), QueryF64(1.1)},
		{"text", ParamTypeString(), QueryString("x")},
		{"when", ParamTypeDateTime(), QueryString("2026-07-28T12:34:56Z")},
		{"value", ParamTypeValue(), QueryArray(QueryBool(true), QueryI64(1))},
		{"object", ParamTypeObject(), QueryObject(map[string]QueryValue{"ok": QueryBool(true)})},
		{"array", ParamTypeArray(ParamTypeBool()), QueryArray(QueryBool(true), QueryBool(false))},
	}
	for _, test := range valid {
		if err := request.InsertTypedParameter(test.name, test.kind, test.value); err != nil {
			t.Fatalf("valid typed parameter %s failed: %v", test.name, err)
		}
	}
	body, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	for _, expected := range []string{
		`"flag":true`,
		`"f32":1.1`,
		`"when":"2026-07-28T12:34:56.000Z"`,
		`"array":{"array":"bool"}`,
	} {
		if !strings.Contains(string(body), expected) {
			t.Fatalf("typed request missing %s: %s", expected, body)
		}
	}

	invalid := []struct {
		name  string
		kind  QueryParamType
		value QueryValue
	}{
		{"bool", ParamTypeBool(), QueryI64(1)},
		{"i64", ParamTypeI64(), QueryF64(1)},
		{"f64", ParamTypeF64(), QueryF64(math.Inf(1))},
		{"f32", ParamTypeF32(), QueryF64(math.MaxFloat64)},
		{"string", ParamTypeString(), QueryBool(true)},
		{"datetime", ParamTypeDateTime(), QueryString("28 July 2026")},
		{"bytes", ParamTypeBytes(), QueryString("AQID")},
		{"object", ParamTypeObject(), QueryArray()},
		{"array", ParamTypeArray(ParamTypeBool()), QueryArray(QueryBool(true), QueryI64(0))},
	}
	for _, test := range invalid {
		candidate := NewReadQueryRequest(Read())
		if err := candidate.InsertTypedParameter(test.name, test.kind, test.value); err == nil {
			t.Fatalf("invalid typed parameter %s unexpectedly succeeded", test.name)
		}
		if len(candidate.parameters) != 0 || len(candidate.types) != 0 {
			t.Fatalf("invalid typed parameter %s partially mutated the request", test.name)
		}
	}

	untyped := NewReadQueryRequest(Read())
	if err := untyped.InsertUntypedParameter("raw", QueryBool(true)); err != nil {
		t.Fatal(err)
	}
	if err := untyped.InsertTypedParameter("typed", ParamTypeBool(), QueryBool(true)); !errors.Is(err, ErrMixedParameterModes) {
		t.Fatalf("typed-after-untyped should fail with mixed mode: %v", err)
	}
	typed := NewReadQueryRequest(Read())
	if err := typed.InsertTypedParameter("typed", ParamTypeBool(), QueryBool(true)); err != nil {
		t.Fatal(err)
	}
	if err := typed.InsertUntypedParameter("raw", QueryBool(true)); !errors.Is(err, ErrMixedParameterModes) {
		t.Fatalf("untyped-after-typed should fail with mixed mode: %v", err)
	}
	if err := typed.InsertTypedParameter("typed", ParamTypeBool(), QueryBool(false)); !errors.Is(err, ErrDuplicateParameter) {
		t.Fatalf("duplicate typed parameter should fail: %v", err)
	}
	if err := NewReadQueryRequest(Read()).InsertTypedParameter("", ParamTypeBool(), QueryBool(true)); !errors.Is(err, ErrEmptyParameterName) {
		t.Fatalf("empty typed parameter name should fail: %v", err)
	}
}

func TestTypedObjectFieldsNormalizeAndDeclareEachField(t *testing.T) {
	rows := ParamTypeArray(ParamTypeObjectFields(map[string]QueryParamType{
		"email": ParamTypeString(),
		"at":    ParamTypeDateTime(),
		"audit": ParamTypeObjectFields(map[string]QueryParamType{"seenAt": ParamTypeDateTime(), "note": ParamTypeValue()}),
	}))
	request := WriteQuery("import")
	request.ParamArray("rows", []any{
		map[string]any{"email": "a@example.com", "at": "2026-06-01T05:00:00+09:00", "audit": map[string]any{"seenAt": DateTimeFromMillis(0), "note": nil}},
		map[string]any{"email": "b@example.com", "at": time.UnixMilli(1_000).UTC(), "audit": map[string]any{"seenAt": "2026-06-01T00:00:00.250Z", "note": "text"}},
	}, *rows.inner)
	body, err := json.Marshal(request.Returning())
	if err != nil {
		t.Fatal(err)
	}
	var decoded struct {
		Parameters     map[string]any `json:"parameters"`
		ParameterTypes map[string]any `json:"parameter_types"`
	}
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatal(err)
	}
	wantTypes := map[string]any{"rows": map[string]any{"array": map[string]any{"object": map[string]any{
		"email": "string",
		"at":    "date_time",
		"audit": map[string]any{"object": map[string]any{"seenAt": "date_time", "note": "value"}},
	}}}}
	if !reflect.DeepEqual(decoded.ParameterTypes, wantTypes) {
		t.Fatalf("parameter types = %#v", decoded.ParameterTypes)
	}
	wantRows := []any{
		map[string]any{"email": "a@example.com", "at": "2026-05-31T20:00:00.000Z", "audit": map[string]any{"seenAt": "1970-01-01T00:00:00.000Z", "note": nil}},
		map[string]any{"email": "b@example.com", "at": "1970-01-01T00:00:01.000Z", "audit": map[string]any{"seenAt": "2026-06-01T00:00:00.250Z", "note": "text"}},
	}
	if !reflect.DeepEqual(decoded.Parameters["rows"], wantRows) {
		t.Fatalf("rows = %#v", decoded.Parameters["rows"])
	}

	valid := func() map[string]any {
		return map[string]any{"email": "a@example.com", "at": "2026-06-01T00:00:00Z", "audit": map[string]any{"seenAt": "2026-06-01T00:00:00Z", "note": int64(1)}}
	}
	with := func(field string, value any) map[string]any {
		row := valid()
		row[field] = value
		return row
	}
	without := func(field string) map[string]any {
		row := valid()
		delete(row, field)
		return row
	}
	for _, test := range []struct {
		row     any
		is      error
		message string
	}{
		{with("at", "2026-06-01"), ErrInvalidDateTimeParameter, "rows[0].at"},
		{with("at", nil), ErrInvalidDateTimeParameter, "rows[0].at"},
		{with("audit", map[string]any{"seenAt": "nope", "note": nil}), ErrInvalidDateTimeParameter, "rows[0].audit.seenAt"},
		{without("at"), ErrObjectFieldMismatch, `rows[0]: helix: object fields do not match the declared fields (missing: ["at"], undeclared: [])`},
		{with("createdAt", "2026-06-01T00:00:00Z"), ErrObjectFieldMismatch, `undeclared: ["createdAt"]`},
		{with("audit", map[string]any{"seenAt": "2026-06-01T00:00:00Z"}), ErrObjectFieldMismatch, "rows[0].audit"},
		{"not an object", ErrInvalidParameterType, ""},
	} {
		candidate := NewWriteQueryRequest(Write())
		err := candidate.InsertTypedParameter("rows", rows, QueryArray(test.row))
		if !errors.Is(err, test.is) || !strings.Contains(err.Error(), test.message) {
			t.Fatalf("row %#v: got %v, want %v containing %q", test.row, err, test.is, test.message)
		}
		if len(candidate.parameters) != 0 || len(candidate.types) != 0 {
			t.Fatalf("invalid row %#v partially mutated the request", test.row)
		}
	}
	if err := NewWriteQueryRequest(Write()).InsertTypedParameter("row", ParamTypeObjectFields(nil), QueryObject(nil)); !errors.Is(err, ErrEmptyObjectFields) {
		t.Fatalf("empty object fields should fail: %v", err)
	}
	for _, fields := range []map[string]QueryParamType{
		{"": ParamTypeString()},
		{"at": ParamTypeDateTime(), "": ParamTypeString()},
		{"outer": ParamTypeArray(ParamTypeObjectFields(map[string]QueryParamType{"": ParamTypeDateTime()}))},
	} {
		candidate := NewWriteQueryRequest(Write())
		err := candidate.InsertTypedParameter("row", ParamTypeObjectFields(fields), QueryObject(nil))
		if !errors.Is(err, ErrEmptyObjectFieldName) {
			t.Fatalf("empty object field name in %#v should fail: %v", fields, err)
		}
		if len(candidate.parameters) != 0 || len(candidate.types) != 0 {
			t.Fatalf("empty field name in %#v partially mutated the request", fields)
		}
		if _, err := json.Marshal(ParamTypeObjectFields(fields)); !errors.Is(err, ErrEmptyObjectFieldName) {
			t.Fatalf("marshaling %#v should fail: %v", fields, err)
		}
	}
	for _, raw := range []string{`{"object":{"":"string"}}`, `{"array":{"object":{"a":"i64","":"i64"}}}`} {
		var parsed QueryParamType
		if err := json.Unmarshal([]byte(raw), &parsed); !errors.Is(err, ErrEmptyObjectFieldName) {
			t.Fatalf("unmarshaling %s should fail: %v", raw, err)
		}
	}

	declared := map[string]QueryParamType{"at": ParamTypeDateTime()}
	fields := ParamTypeObjectFields(declared)
	declared["extra"] = ParamTypeI64()
	if len(fields.Fields()) != 1 {
		t.Fatalf("object fields must not alias the caller's map: %#v", fields.Fields())
	}
	fields.Fields()["extra"] = ParamTypeI64()
	if len(fields.Fields()) != 1 {
		t.Fatalf("Fields must return a copy: %#v", fields.Fields())
	}
	if ParamTypeObject().Fields() != nil {
		t.Fatal("an untyped object has no declared fields")
	}
	// Malformed composite types are rejected rather than dereferenced.
	if (QueryParamType{kind: paramKindRecord}).Fields() != nil {
		t.Fatal("a record without fields has no declared fields")
	}
	for _, malformed := range []QueryParamType{{kind: paramKindRecord}, {kind: paramKindNullable}} {
		if _, err := normalizeTypedQueryValue(malformed, map[string]any{}, "p"); !errors.Is(err, ErrInvalidParameterType) {
			t.Fatalf("malformed %#v: got %v", malformed, err)
		}
	}
}

func TestNullableFieldsAcceptNilOrTheirInnerType(t *testing.T) {
	rows := ParamTypeArray(ParamTypeObjectFields(map[string]QueryParamType{
		"name":      ParamTypeString(),
		"deletedAt": ParamTypeNullable(ParamTypeDateTime()),
	}))
	request := NewWriteQueryRequest(Write())
	if err := request.InsertTypedParameter("rows", rows, QueryArray(
		map[string]any{"name": "Ada", "deletedAt": nil},
		map[string]any{"name": "Grace", "deletedAt": "2026-06-01T05:00:00+09:00"},
	)); err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	var decoded struct {
		Parameters     map[string]any `json:"parameters"`
		ParameterTypes map[string]any `json:"parameter_types"`
	}
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatal(err)
	}
	wantTypes := map[string]any{"rows": map[string]any{"array": map[string]any{"object": map[string]any{
		"name":      "string",
		"deletedAt": map[string]any{"nullable": "date_time"},
	}}}}
	if !reflect.DeepEqual(decoded.ParameterTypes, wantTypes) {
		t.Fatalf("parameter types = %#v", decoded.ParameterTypes)
	}
	wantRows := []any{
		map[string]any{"name": "Ada", "deletedAt": nil},
		map[string]any{"name": "Grace", "deletedAt": "2026-05-31T20:00:00.000Z"},
	}
	if !reflect.DeepEqual(decoded.Parameters["rows"], wantRows) {
		t.Fatalf("rows = %#v", decoded.Parameters["rows"])
	}
	// A nullable field may be omitted and stays absent, as the server keeps
	// it; a field that is not nullable must be present, an undeclared one is
	// rejected, and a set value is still checked.
	omitted, err := normalizeTypedQueryValue(rows, QueryArray(map[string]any{"name": "Ada"}), "rows")
	if err != nil || !reflect.DeepEqual(omitted, []QueryValue{map[string]QueryValue{"name": QueryString("Ada")}}) {
		t.Fatalf("an omitted nullable field stays absent: %#v, %v", omitted, err)
	}
	for _, test := range []struct {
		row     any
		is      error
		message string
	}{
		{map[string]any{"deletedAt": nil}, ErrObjectFieldMismatch, `(missing: ["name"], undeclared: [])`},
		{map[string]any{"name": "Ada", "note": 1}, ErrObjectFieldMismatch, `(missing: [], undeclared: ["note"])`},
		{map[string]any{"name": "Ada", "deletedAt": "2026-06-01"}, ErrInvalidDateTimeParameter, "rows[0].deletedAt"},
	} {
		err := NewWriteQueryRequest(Write()).InsertTypedParameter("rows", rows, QueryArray(test.row))
		if !errors.Is(err, test.is) || !strings.Contains(err.Error(), test.message) {
			t.Fatalf("row %#v: got %v, want %v containing %q", test.row, err, test.is, test.message)
		}
	}
	if err := NewReadQueryRequest(Read()).InsertTypedParameter("at", ParamTypeNullable(ParamTypeDateTime()), nil); err != nil {
		t.Fatalf("a top-level nullable accepts nil: %v", err)
	}
}

// A typed nil is nil to a nullable type: a nil *time.Time in an optional
// column, a nil map or slice. A set pointer stands for the value it points
// to, and a typed nil is still rejected where nil is not accepted.
func TestNullableTypesTreatTypedNilsAsNull(t *testing.T) {
	at := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	var unset *time.Time
	pointer := &at
	for _, test := range []struct {
		name  string
		ty    QueryParamType
		value any
		want  QueryValue
	}{
		{"nil *time.Time", ParamTypeNullable(ParamTypeDateTime()), unset, QueryNull()},
		{"set *time.Time", ParamTypeNullable(ParamTypeDateTime()), &at, QueryString("2026-06-01T00:00:00.000Z")},
		{"**time.Time", ParamTypeNullable(ParamTypeDateTime()), &pointer, QueryString("2026-06-01T00:00:00.000Z")},
		{"nil **time.Time", ParamTypeNullable(ParamTypeDateTime()), (**time.Time)(nil), QueryNull()},
		{"nil slice", ParamTypeNullable(ParamTypeArray(ParamTypeString())), []string(nil), QueryNull()},
		{"nil map", ParamTypeNullable(ParamTypeObjectFields(map[string]QueryParamType{"a": ParamTypeI64()})), map[string]any(nil), QueryNull()},
		{"nil *string", ParamTypeNullable(ParamTypeString()), (*string)(nil), QueryNull()},
	} {
		got, err := normalizeTypedQueryValue(test.ty, test.value, "p")
		if err != nil || !reflect.DeepEqual(got, test.want) {
			t.Fatalf("%s: got %#v, %v; want %#v", test.name, got, err, test.want)
		}
	}

	// In bulk rows: the reviewer-reported case.
	rows := ParamTypeArray(ParamTypeObjectFields(map[string]QueryParamType{
		"name":      ParamTypeString(),
		"deletedAt": ParamTypeNullable(ParamTypeDateTime()),
	}))
	request := NewWriteQueryRequest(Write())
	if err := request.InsertTypedParameter("rows", rows, QueryArray(
		map[string]any{"name": "Ada", "deletedAt": unset},
		map[string]any{"name": "Grace", "deletedAt": &at},
	)); err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), `"rows":[{"deletedAt":null,"name":"Ada"},{"deletedAt":"2026-06-01T00:00:00.000Z","name":"Grace"}]`) {
		t.Fatalf("typed nil rows = %s", body)
	}

	// Without a nullable declaration a typed nil is still invalid.
	for _, ty := range []QueryParamType{ParamTypeDateTime(), ParamTypeString(), ParamTypeArray(ParamTypeString())} {
		if _, err := normalizeTypedQueryValue(ty, unset, "p"); err == nil {
			t.Fatalf("%#v accepted a nil *time.Time", ty)
		}
	}
	// A set pointer to the wrong type is still checked.
	text := "2026-06-01"
	if _, err := normalizeTypedQueryValue(ParamTypeNullable(ParamTypeDateTime()), &text, "p"); !errors.Is(err, ErrInvalidDateTimeParameter) {
		t.Fatalf("a pointer to an invalid datetime: %v", err)
	}
}

// With several invalid fields, the first in name order is reported every
// time, as on the server, rather than whichever map iteration reached first.
func TestObjectFieldErrorsAreReportedInNameOrder(t *testing.T) {
	declared := map[string]QueryParamType{}
	value := map[string]any{}
	for index := 0; index < 32; index++ {
		name := fmt.Sprintf("f%02d", index)
		declared[name] = ParamTypeDateTime()
		value[name] = "not a datetime " + name
	}
	record := ParamTypeObjectFields(declared)
	for run := 0; run < 200; run++ {
		_, err := normalizeTypedQueryValue(record, value, "row")
		var pathErr *PathError
		if !errors.As(err, &pathErr) || pathErr.Path != "row.f00" {
			t.Fatalf("run %d reported %v, want row.f00", run, err)
		}
	}
	// Declaration validation reports its first invalid field in name order too.
	invalid := map[string]QueryParamType{}
	for index := 0; index < 32; index++ {
		invalid[fmt.Sprintf("f%02d", index)] = QueryParamType{kind: paramKindArray}
	}
	malformed := ParamTypeObjectFields(invalid)
	for run := 0; run < 200; run++ {
		var pathErr *PathError
		if err := malformed.Validate(); !errors.As(err, &pathErr) || pathErr.Path != "f00" {
			t.Fatalf("run %d reported %v, want f00", run, err)
		}
	}
}

// QueryParamType and ParamRef stay comparable, so they work with == and as
// map keys whatever type they hold.
func TestParamTypesAndRefsStayComparable(t *testing.T) {
	record := ParamTypeObjectFields(map[string]QueryParamType{"at": ParamTypeDateTime()})
	same := record
	if ParamTypeString() != ParamTypeString() || same != record || record == ParamTypeObject() {
		t.Fatal("parameter types compare by kind, and composite types by identity")
	}
	refs := map[ParamRef]bool{{Name: "rows", Type: record}: true, {Name: "at", Type: ParamTypeNullable(ParamTypeDateTime())}: true}
	if !refs[ParamRef{Name: "rows", Type: record}] || len(refs) != 2 {
		t.Fatalf("param refs must work as map keys: %#v", refs)
	}
}

func TestFloatParametersAcceptEveryIntegerWidth(t *testing.T) {
	request := NewReadQueryRequest(Read())
	values := []struct {
		name  string
		value any
	}{
		{"i", int(-2)}, {"i8", int8(-3)}, {"i16", int16(-4)}, {"i32", int32(-5)}, {"i64", int64(-6)},
		{"u", uint(7)}, {"u8", uint8(8)}, {"u16", uint16(9)}, {"u32", uint32(10)}, {"u64", uint64(11)},
	}
	for _, value := range values {
		request.ParamF64("f64_"+value.name, value.value)
		request.ParamF32("f32_"+value.name, value.value)
	}
	if err := request.Validate(); err != nil {
		t.Fatalf("integer-width float parameters failed: %v", err)
	}
	body, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	for _, expected := range []string{`"f64_i":-2`, `"f32_u64":11`} {
		if !strings.Contains(string(body), expected) {
			t.Fatalf("float parameter missing %s: %s", expected, body)
		}
	}

	rejected := NewReadQueryRequest(Read())
	rejected.ParamF64("text", "not-a-number")
	if !errors.Is(rejected.Validate(), ErrInvalidParameterType) {
		t.Fatal("non-numeric float parameter unexpectedly accepted")
	}
}

func TestParamObjectRejectsInnerType(t *testing.T) {
	// Object parameters have no element type in the query AST, so an inner
	// type passed to ParamObject can never be serialized. It must be rejected
	// instead of being silently dropped from the request.
	request := NewReadQueryRequest(Read())
	request.ParamObject("metadata", map[string]any{"nested": true}, ParamTypeString())
	if err := request.Validate(); !errors.Is(err, ErrObjectParameterInnerType) {
		t.Fatalf("object parameter with inner type should be rejected, got %v", err)
	}
	if _, err := json.Marshal(request); !errors.Is(err, ErrObjectParameterInnerType) {
		t.Fatalf("marshaling object parameter with inner type should fail, got %v", err)
	}

	// The same value without an inner type stays valid and serializes as an
	// object parameter.
	valid := NewReadQueryRequest(Read())
	valid.ParamObject("metadata", map[string]any{"nested": true})
	if err := valid.Validate(); err != nil {
		t.Fatalf("object parameter without inner type failed: %v", err)
	}
	body, err := json.Marshal(valid)
	if err != nil {
		t.Fatal(err)
	}
	for _, expected := range []string{`"metadata":"object"`, `"metadata":{"nested":true}`} {
		if !strings.Contains(string(body), expected) {
			t.Fatalf("object parameter missing %s: %s", expected, body)
		}
	}
}

func TestTypedDateTimeParameterAcceptsSameValuesAsConvenienceHelper(t *testing.T) {
	// The convenience helper ParamDateTime accepts DateTime, time.Time, RFC3339
	// strings and epoch-millis ints. The low-level typed insertion path
	// (WithTypedParameter / InsertTypedParameter with ParamTypeDateTime) must
	// accept the same values so both insertion styles serialize identically.
	millis := int64(1_776_000_000_000)
	expected, err := DateTimeFromMillis(millis).RFC3339()
	if err != nil {
		t.Fatal(err)
	}

	convenience := NewReadQueryRequest(Read())
	convenience.ParamDateTime("t", millis)

	typed := NewReadQueryRequest(Read())
	typed.WithTypedParameter("t_millis", ParamTypeDateTime(), QueryI64(millis))
	typed.WithTypedParameter("t_rfc3339", ParamTypeDateTime(), QueryString(expected))
	typed.WithTypedParameter("t_time", ParamTypeDateTime(), time.UnixMilli(millis))
	typed.WithTypedParameter("t_datetime", ParamTypeDateTime(), DateTimeFromMillis(millis))

	if err := typed.Validate(); err != nil {
		t.Fatalf("typed datetime parameters failed: %v", err)
	}
	convenienceBody, err := json.Marshal(convenience)
	if err != nil {
		t.Fatal(err)
	}
	typedBody, err := json.Marshal(typed)
	if err != nil {
		t.Fatal(err)
	}
	var conveniencePayload struct {
		Parameters map[string]string `json:"parameters"`
	}
	if err := json.Unmarshal(convenienceBody, &conveniencePayload); err != nil {
		t.Fatal(err)
	}
	if got := conveniencePayload.Parameters["t"]; got != expected {
		t.Fatalf("convenience datetime parameter unexpected value: got %s want %s", got, expected)
	}
	var typedPayload struct {
		Parameters map[string]string `json:"parameters"`
	}
	if err := json.Unmarshal(typedBody, &typedPayload); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"t_millis", "t_rfc3339", "t_time", "t_datetime"} {
		if got := typedPayload.Parameters[name]; got != expected {
			t.Fatalf("typed datetime parameter %s serialized as %s, want %s", name, got, expected)
		}
	}

	rejected := NewReadQueryRequest(Read())
	rejected.WithTypedParameter("bad", ParamTypeDateTime(), QueryBool(true))
	if !errors.Is(rejected.Validate(), ErrInvalidDateTimeParameter) {
		t.Fatal("non-date typed datetime parameter unexpectedly accepted")
	}
}
func TestBatchDecodersCoverClosedVariantsAndMalformedShapes(t *testing.T) {
	for _, input := range []string{
		`"prev_not_empty"`,
		`{"var_not_empty":"users"}`,
		`{"var_empty":"users"}`,
		`{"var_min_size":["users",0]}`,
	} {
		var condition BatchCondition
		if err := json.Unmarshal([]byte(input), &condition); err != nil {
			t.Fatalf("valid batch condition %s failed to decode: %v", input, err)
		}
		body, err := json.Marshal(condition)
		if err != nil {
			t.Fatalf("decoded batch condition %s failed to encode: %v", input, err)
		}
		if string(body) != input {
			t.Fatalf("batch condition changed across round trip: before=%s after=%s", input, body)
		}
	}
	for _, input := range []string{
		`{"var_not_empty":"users","var_empty":"users"}`,
		`{"var_not_empty":1}`,
		`{"var_min_size":"users"}`,
		`{"var_min_size":["users","1"]}`,
		`{"future":"users"}`,
		`null`,
		`[]`,
		`{`,
	} {
		var condition BatchCondition
		if err := json.Unmarshal([]byte(input), &condition); err == nil {
			t.Fatalf("malformed batch condition unexpectedly decoded: %s", input)
		}
	}

	for _, input := range []string{
		`{"query":{"name":"users","root":{"nodes":"all"},"condition":"prev_not_empty"}}`,
		`{"for_each":{"param":"items","body":[]}}`,
	} {
		var entry BatchEntry
		if err := json.Unmarshal([]byte(input), &entry); err != nil {
			t.Fatalf("valid batch entry %s failed to decode: %v", input, err)
		}
		body, err := json.Marshal(entry)
		if err != nil {
			t.Fatalf("decoded batch entry %s failed to encode: %v", input, err)
		}
		if string(body) != input {
			t.Fatalf("batch entry changed across round trip: before=%s after=%s", input, body)
		}
	}
	for _, input := range []string{
		`{}`,
		`{"query":{},"for_each":{"param":"items","body":[]}}`,
		`{"future":{}}`,
		`{"query":{}}`,
		`{"for_each":{"param":1,"body":[]}}`,
		`[]`,
		`{`,
	} {
		var entry BatchEntry
		if err := json.Unmarshal([]byte(input), &entry); err == nil {
			t.Fatalf("malformed batch entry unexpectedly decoded: %s", input)
		}
	}

	readInput := `{"entries":[{"query":{"name":"users","root":{"nodes":"all"},"condition":"prev_not_empty"}}],"returns":[]}`
	var read ReadBatch
	if err := json.Unmarshal([]byte(readInput), &read); err != nil {
		t.Fatalf("valid read batch failed to decode: %v", err)
	}
	readBody, err := json.Marshal(&read)
	if err != nil {
		t.Fatalf("decoded read batch failed to encode: %v", err)
	}
	if string(readBody) != readInput {
		t.Fatalf("read batch changed across round trip: before=%s after=%s", readInput, readBody)
	}

	writeInput := `{"entries":[{"for_each":{"param":"items","body":[]}}],"returns":["created"]}`
	var write WriteBatch
	if err := json.Unmarshal([]byte(writeInput), &write); err != nil {
		t.Fatalf("valid write batch failed to decode: %v", err)
	}
	writeBody, err := json.Marshal(&write)
	if err != nil {
		t.Fatalf("decoded write batch failed to encode: %v", err)
	}
	if string(writeBody) != writeInput {
		t.Fatalf("write batch changed across round trip: before=%s after=%s", writeInput, writeBody)
	}

	for _, batch := range []any{&ReadBatch{}, &WriteBatch{}} {
		if err := json.Unmarshal([]byte(`{`), batch); err == nil {
			t.Fatalf("malformed batch unexpectedly decoded as %T", batch)
		}
	}
	var nilBatch *batchBase
	if err := nilBatch.Validate(); err == nil {
		t.Fatal("nil batch unexpectedly validated")
	}
	if err := (BatchQuery{}).Validate(); err == nil {
		t.Fatal("zero-value batch query unexpectedly validated")
	}
	if _, err := json.Marshal(BatchQuery{}); err == nil {
		t.Fatal("zero-value batch query unexpectedly marshaled")
	}
}

func TestClientExec(t *testing.T) {
	var capturedPath string
	var capturedAuth string
	var capturedWriter string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedPath = r.URL.Path
		capturedAuth = r.Header.Get("Authorization")
		capturedWriter = r.Header.Get("x-helix-require-writer")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"users":[{"$id":9223372036854775807,"name":"Alice"}]}`))
	}))
	defer server.Close()
	client, err := NewClient(server.URL, WithAPIKey("hx_secret"))
	if err != nil {
		t.Fatal(err)
	}
	var out findUsersResponse
	if err := client.Exec(context.Background(), findUsers("acme", 25), &out, WriterOnly()); err != nil {
		t.Fatal(err)
	}
	if capturedPath != "/v2/query" {
		t.Fatalf("unexpected path %s", capturedPath)
	}
	if capturedAuth != "Bearer hx_secret" || capturedWriter != "true" {
		t.Fatalf("headers not set: auth=%q writer=%q", capturedAuth, capturedWriter)
	}
	if got := out.Users[0].ID.String(); got != "9223372036854775807" {
		t.Fatalf("large id lost precision: %s", got)
	}
}

func TestClientExecConflictError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"error":"transaction_conflict","msg":"conflict","retryable":true}`))
	}))
	defer server.Close()
	client, err := NewClient(server.URL)
	if err != nil {
		t.Fatal(err)
	}

	var out findUsersResponse
	err = client.Exec(context.Background(), findUsers("acme", 25), &out)
	if err == nil {
		t.Fatal("expected conflict error")
	}
	var helixErr *HelixError
	if !errors.As(err, &helixErr) {
		t.Fatalf("expected HelixError, got %T", err)
	}
	if helixErr.Kind != ErrorRemote || helixErr.StatusCode != http.StatusConflict {
		t.Fatalf("unexpected error kind/status: kind=%s status=%d", helixErr.Kind, helixErr.StatusCode)
	}
	if !strings.Contains(helixErr.Details, "conflict") {
		t.Fatalf("expected conflict details, got %q", helixErr.Details)
	}
	if !errors.Is(err, ErrConflict) {
		t.Fatal("expected errors.Is to detect ErrConflict")
	}
	if !IsConflict(err) {
		t.Fatal("expected IsConflict to detect a transaction conflict")
	}
}

func TestClientExecUniqueViolationIsNotAConflict(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"error":"unique_constraint_violation","msg":"taken","retryable":false}`))
	}))
	defer server.Close()
	client, err := NewClient(server.URL)
	if err != nil {
		t.Fatal(err)
	}

	var out findUsersResponse
	err = client.Exec(context.Background(), findUsers("acme", 25), &out)
	var helixErr *HelixError
	if !errors.As(err, &helixErr) || helixErr.StatusCode != http.StatusConflict || helixErr.Code != "unique_constraint_violation" {
		t.Fatalf("expected a 409 unique_constraint_violation, got %v", err)
	}
	if IsConflict(err) || errors.Is(err, ErrConflict) || IsRetryable(err) {
		t.Fatal("a duplicate unique value is neither a conflict nor retryable")
	}
}

func TestClientExecWarmNoContentIsSuccess(t *testing.T) {
	var warmHeader string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		warmHeader = r.Header.Get("x-helix-warm")
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := NewClient(server.URL)
	if err != nil {
		t.Fatal(err)
	}

	var out findUsersResponse
	if err := client.Exec(context.Background(), findUsers("acme", 25), &out, WarmOnly()); err != nil {
		t.Fatal(err)
	}
	if warmHeader != "true" {
		t.Fatalf("expected warm header, got %q", warmHeader)
	}
}

func TestClientUnknownWriteOutcomeIsTerminalAndSentOnce(t *testing.T) {
	for _, testCase := range []struct {
		name string
		body string
		code QueryErrorCode
	}{
		{
			name: "direct server",
			body: `{"error":"writer_fenced_commit_outcome_unknown","msg":"write outcome is unknown","retryable":false}`,
			code: QueryErrorCode("writer_fenced_commit_outcome_unknown"),
		},
		{
			name: "hosted gateway",
			body: `{"error":"write_outcome_unknown","msg":"write outcome is unknown; the operation was not replayed","retryable":false}`,
			code: QueryErrorCode("write_outcome_unknown"),
		},
		{
			name: "hosted gateway before the shared envelope",
			body: `{"code":"WRITE_OUTCOME_UNKNOWN","error":"write outcome is unknown","retryable":false}`,
			code: QueryErrorCode("WRITE_OUTCOME_UNKNOWN"),
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			requestCount := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requestCount++
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(testCase.body))
			}))
			defer server.Close()
			client, err := NewClient(server.URL)
			if err != nil {
				t.Fatal(err)
			}

			request := WriteQuery("create_user").
				VarAs("created", G().AddN("User", Props{Prop("name", "Ada")})).
				Returning("created")
			err = client.Exec(context.Background(), request, nil)
			var helixErr *HelixError
			if !errors.As(err, &helixErr) {
				t.Fatalf("expected HelixError, got %T", err)
			}
			if requestCount != 1 {
				t.Fatalf("write executed %d times, want exactly once", requestCount)
			}
			if helixErr.Code != testCase.code {
				t.Fatalf("unexpected error code %q", helixErr.Code)
			}
			if helixErr.Retryable == nil || *helixErr.Retryable {
				t.Fatalf("retryable = %v, want explicit false", helixErr.Retryable)
			}
			if IsRetryable(err) {
				t.Fatal("unknown write outcome must not be retryable")
			}
		})
	}
}

func TestLostResponseGatewayProbe(t *testing.T) {
	baseURL := os.Getenv("HELIX_LOST_RESPONSE_GATEWAY_URL")
	if baseURL == "" {
		t.Skip("real lost-response gateway fixture is not configured")
	}
	probeID := os.Getenv("HELIX_LOST_RESPONSE_PROBE_ID")
	if probeID == "" {
		t.Fatal("HELIX_LOST_RESPONSE_PROBE_ID is required")
	}
	client, err := NewClient(baseURL, WithAPIKey(os.Getenv("HELIX_LOST_RESPONSE_API_KEY")))
	if err != nil {
		t.Fatal(err)
	}
	request := WriteQuery("lost_response_probe").
		VarAs(
			"created",
			G().AddN("LostResponseProbe", Props{Prop("business_id", probeID)}),
		).
		Returning("created")
	err = client.Exec(context.Background(), request, nil)
	var helixErr *HelixError
	if !errors.As(err, &helixErr) {
		t.Fatalf("expected HelixError, got %T", err)
	}
	if helixErr.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", helixErr.StatusCode)
	}
	if helixErr.Code != QueryErrorCode("write_outcome_unknown") {
		t.Fatalf("code = %q, want write_outcome_unknown", helixErr.Code)
	}
	if helixErr.Retryable == nil || *helixErr.Retryable {
		t.Fatalf("retryable = %v, want explicit false", helixErr.Retryable)
	}
	if IsConflict(err) || IsRetryable(err) {
		t.Fatal("unknown write outcome must be terminal and non-retryable")
	}
}

func TestSearchConsistencySerializesOnlyWhenEventual(t *testing.T) {
	read := func() *QueryRequest { return NewReadQueryRequest(Read().Returning()) }
	if read().SearchConsistency() != SearchConsistencyStrong {
		t.Fatal("requests default to strong search")
	}
	strong, err := MarshalRequest(read().WithSearchConsistency(SearchConsistencyStrong))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(strong), "search_consistency") {
		t.Fatalf("strong search must be omitted: %s", strong)
	}
	eventual, err := MarshalRequest(read().WithSearchConsistency(SearchConsistencyEventual))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(eventual), `"search_consistency":"eventual"`) {
		t.Fatalf("eventual search must serialize: %s", eventual)
	}
	write := NewWriteQueryRequest(Write().Returning())
	if err := write.SetSearchConsistency(SearchConsistencyEventual); !errors.Is(err, ErrEventualWriteSearchConsistency) {
		t.Fatalf("write eventual error = %v", err)
	}
	if _, err := MarshalRequest(NewWriteQueryRequest(Write().Returning()).WithSearchConsistency(SearchConsistencyEventual)); !errors.Is(err, ErrEventualWriteSearchConsistency) {
		t.Fatalf("write eventual marshal error = %v", err)
	}
	if err := read().SetSearchConsistency("sometimes"); !errors.Is(err, ErrUnknownSearchConsistency) {
		t.Fatalf("unknown consistency error = %v", err)
	}
}

func TestIndexBackpressureIsRetryable(t *testing.T) {
	err := decodeRemoteError([]byte(`{"error":"index_backpressure","msg":"index backpressure","retryable":true}`), "fallback", http.StatusTooManyRequests)
	if !IsRetryable(err) || !IsIndexBackpressure(err) || IsConflict(err) {
		t.Fatalf("remote backpressure classification: %v", err)
	}
	embedded := &HelixError{Kind: ErrorEmbedded, Code: QueryErrorCodeIndexBackpressure}
	if !IsRetryable(embedded) || !IsIndexBackpressure(embedded) {
		t.Fatal("embedded backpressure is retryable")
	}
	if IsRetryable(&HelixError{Kind: ErrorEmbedded, Code: "invalid_query"}) {
		t.Fatal("other embedded errors are not retryable")
	}
}

func TestRemoteRetryabilityRequiresExplicitBooleanTrue(t *testing.T) {
	for _, testCase := range []struct {
		body     string
		expected bool
	}{
		{`{"error":"busy","retryable":true}`, true},
		{`{"error":"unknown","retryable":false}`, false},
		{`{"error":"malformed","retryable":"true"}`, false},
		{`{"error":"missing"}`, false},
	} {
		err := decodeRemoteError([]byte(testCase.body), "fallback", http.StatusServiceUnavailable)
		if IsRetryable(err) != testCase.expected {
			t.Fatalf("body %s retryable = %t, want %t", testCase.body, IsRetryable(err), testCase.expected)
		}
	}
}

// Structured server details are kept as raw JSON text, so HelixError stays
// comparable and equal errors compare equal.
func TestRemoteErrorsKeepServerDetailsAndStayComparable(t *testing.T) {
	for _, testCase := range []struct {
		body    string
		details string
	}{
		{`{"error":"cypher_error","msg":"failed","details":{"line":1}}`, `{"line":1}`},
		{`{"error":"legacy","details":[1]}`, `[1]`},
		{`{"error":"cypher_error","msg":"failed"}`, ""},
	} {
		first := decodeRemoteError([]byte(testCase.body), "fallback", http.StatusBadRequest)
		second := decodeRemoteError([]byte(testCase.body), "fallback", http.StatusBadRequest)
		if first.ServerDetails != testCase.details {
			t.Fatalf("body %s details = %q, want %q", testCase.body, first.ServerDetails, testCase.details)
		}
		if *first != *second {
			t.Fatalf("body %s decoded to unequal errors", testCase.body)
		}
	}
}

func TestClientExecParsesNewLegacyFutureMissingAndMalformedErrors(t *testing.T) {
	cases := []struct {
		body    string
		code    QueryErrorCode
		details string
	}{
		{`{"error":"index_not_found","msg":"missing index"}`, QueryErrorCode("index_not_found"), "missing index"},
		{`{"error":"legacy message","code":"index_not_found"}`, QueryErrorCode("index_not_found"), "legacy message"},
		{`{"error":"future_code","msg":"future message"}`, QueryErrorCode("future_code"), "future message"},
		{`{"error":"message without code"}`, QueryErrorCode(""), "message without code"},
		{"not JSON", QueryErrorCode(""), "not JSON"},
	}

	for _, testCase := range cases {
		t.Run(testCase.body, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(testCase.body))
			}))
			defer server.Close()
			client, err := NewClient(server.URL)
			if err != nil {
				t.Fatal(err)
			}

			err = client.Exec(context.Background(), findUsers("acme", 25), nil)
			var helixErr *HelixError
			if !errors.As(err, &helixErr) {
				t.Fatalf("expected HelixError, got %T", err)
			}
			if helixErr.Code != testCase.code || helixErr.Details != testCase.details {
				t.Fatalf("unexpected remote error: code=%q details=%q", helixErr.Code, helixErr.Details)
			}
		})
	}
}

func TestClientAPIKeyMutationIsRaceSafe(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"users":[]}`))
	}))
	defer server.Close()

	client, err := NewClient(server.URL, WithAPIKey("initial"))
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	errs := make(chan error, 8)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 2000; i++ {
			if i%2 == 0 {
				client.WithAPIKey("updated")
			} else {
				client.ClearAPIKey()
			}
		}
	}()

	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				var out findUsersResponse
				if err := client.Exec(context.Background(), findUsers("acme", 1), &out); err != nil {
					select {
					case errs <- err:
					default:
					}
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	if err := <-errs; err != nil {
		t.Fatal(err)
	}
}

func TestIndexLifecycleResponseDecoders(t *testing.T) {
	operationID := "018f0c58-6bc7-7c56-8d3d-9c5f18a0f001"
	receipt, err := UnmarshalIndexDdlReceipt([]byte(`{"kind":"accepted","operation_id":"` + operationID + `","index_id":"42","generation":"3","future":true}`))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := receipt.(IndexDdlAccepted); !ok {
		t.Fatalf("expected accepted receipt, got %T", receipt)
	}
	status, err := UnmarshalIndexOperationStatus([]byte(`{"status":"blocked","operation_id":"` + operationID + `","index_id":"42","generation":"3","operation_kind":"build","family":"secondary","stage":"scan","attempt":2,"progress":{"entities":"9","input_bytes":"10","output_operations":"11","output_bytes":"12","future":true},"blocker_code":"uniqueness_violation","future":true}`))
	if err != nil {
		t.Fatal(err)
	}
	blocked, ok := status.(*IndexOperationBlocked)
	if !ok || blocked.BlockerCode != IndexBlockerUniquenessViolation {
		t.Fatalf("expected blocked uniqueness status, got %#v", status)
	}
	// What a server reports of an in-memory vector build, in fields this SDK does not model.
	status, err = UnmarshalIndexOperationStatus([]byte(`{"status":"running","operation_id":"` + operationID + `","index_id":"42","generation":"3","operation_kind":"build","family":"vector","stage":"scan","attempt":0,"progress":{"entities":"0","input_bytes":"0","output_operations":"0","output_bytes":"0"},"vector_build_path":{"path":"bulk"},"vector_bulk_build":{"bulk_attempt":2,"bulk_attempt_limit":3,"phase":"discarding","rows_deleted":"40"}}`))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := status.(*IndexOperationRunning); !ok {
		t.Fatalf("expected running status, got %#v", status)
	}
	for _, testCase := range []struct {
		family string
		stage  string
	}{
		{family: "vector", stage: "validate_legacy_physical"},
		{family: "text", stage: "validate_manifests"},
		{family: "substring", stage: "scan_partitions"},
	} {
		status, err := UnmarshalIndexOperationStatus([]byte(`{"status":"queued","operation_id":"` + operationID + `","index_id":"42","generation":"3","operation_kind":"build","family":"` + testCase.family + `","stage":"` + testCase.stage + `","attempt":0,"progress":{"entities":"0","input_bytes":"0","output_operations":"0","output_bytes":"0"}}`))
		if err != nil {
			t.Fatalf("%s build stage %q failed to decode: %v", testCase.family, testCase.stage, err)
		}
		queued, ok := status.(*IndexOperationQueued)
		if !ok || queued.Stage != testCase.stage {
			t.Fatalf("expected queued %s build stage %q, got %#v", testCase.family, testCase.stage, status)
		}
	}
	if _, err := UnmarshalIndexOperationStatus([]byte(`{"status":"queued","operation_id":"` + operationID + `","index_id":"42","generation":"3","operation_kind":"build","family":"text","stage":"await_upload","attempt":0,"progress":{"entities":"0","input_bytes":"0","output_operations":"0","output_bytes":"0"}}`)); err == nil {
		t.Fatal("removed await_upload stage must fail")
	}
	if _, err := UnmarshalIndexDdlReceipt([]byte(`{"kind":"future"}`)); err == nil {
		t.Fatal("unknown receipt tag must fail")
	}
	if _, err := UnmarshalIndexOperationStatus([]byte(`{"status":"queued","operation_id":"018F0C58-6BC7-7C56-8D3D-9C5F18A0F001","index_id":"42","generation":"3","operation_kind":"build","family":"secondary","stage":"scan","attempt":0,"progress":{"entities":"0","input_bytes":"0","output_operations":"0","output_bytes":"0"}}`)); err == nil {
		t.Fatal("noncanonical operation ID must fail")
	}
}

func TestDateTimeFromTimeOutsideUnixNanoRange(t *testing.T) {
	// time.Time.UnixNano is undefined outside 1677-09-21..2262-04-11, and
	// integer division truncates toward zero. Both used to corrupt the stored
	// instant silently; conversion must keep the exact (floored) millisecond.
	cases := []struct {
		input string
		want  string
	}{
		{"0001-01-01T00:00:00.000Z", "0001-01-01T00:00:00.000Z"},
		{"1677-01-01T00:00:00.000Z", "1677-01-01T00:00:00.000Z"},
		{"2262-12-31T23:59:59.999Z", "2262-12-31T23:59:59.999Z"},
		{"2300-01-01T00:00:00.000Z", "2300-01-01T00:00:00.000Z"},
		{"9999-12-31T23:59:59.999Z", "9999-12-31T23:59:59.999Z"},
		{"1969-12-31T23:59:59.9995Z", "1969-12-31T23:59:59.999Z"},
	}
	for _, tc := range cases {
		parsed, err := ParseDateTimeRFC3339(tc.input)
		if err != nil {
			t.Fatalf("%s: %v", tc.input, err)
		}
		got, err := parsed.RFC3339()
		if err != nil {
			t.Fatalf("%s: %v", tc.input, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %s want %s", tc.input, got, tc.want)
		}
	}

	instant := time.Date(2300, time.January, 1, 0, 0, 0, 0, time.UTC)
	gotValue, err := PropertyValueOf(instant)
	if err != nil {
		t.Fatal(err)
	}
	wantValue, err := PropertyValueOf(DateTimeFromMillis(instant.Unix() * 1000))
	if err != nil {
		t.Fatal(err)
	}
	gotProperty, err := json.Marshal(gotValue)
	if err != nil {
		t.Fatal(err)
	}
	wantProperty, err := json.Marshal(wantValue)
	if err != nil {
		t.Fatal(err)
	}
	if string(gotProperty) != string(wantProperty) {
		t.Fatalf("time.Time property value: got %s want %s", gotProperty, wantProperty)
	}
	request := NewReadQueryRequest(Read())
	request.ParamDateTime("t", instant)
	body, err := MarshalRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), `"t":"2300-01-01T00:00:00.000Z"`) {
		t.Fatalf("time.Time parameter serialized to the wrong instant: %s", body)
	}
}

func TestDateTimeParameterAcceptsEveryIntegerWidth(t *testing.T) {
	// ParamI64 and ParamF64 accept every Go integer width (#1032); epoch-millis
	// datetime parameters must too, through both insertion paths.
	const want = "1970-01-01T00:00:00.005Z"
	values := []any{int(5), int8(5), int16(5), int32(5), int64(5), uint(5), uint8(5), uint16(5), uint32(5), uint64(5)}
	for _, value := range values {
		convenience := NewReadQueryRequest(Read())
		convenience.ParamDateTime("t", value)
		typed := NewReadQueryRequest(Read())
		typed.WithTypedParameter("t", ParamTypeDateTime(), value)
		for _, request := range []*QueryRequest{convenience, typed} {
			body, err := MarshalRequest(request)
			if err != nil {
				t.Fatalf("%T: %v", value, err)
			}
			if !strings.Contains(string(body), `"t":"`+want+`"`) {
				t.Fatalf("%T: unexpected body %s", value, body)
			}
		}
	}

	for _, value := range []any{uint64(math.MaxUint64), true, 1.5} {
		convenience := NewReadQueryRequest(Read())
		convenience.ParamDateTime("t", value)
		typed := NewReadQueryRequest(Read())
		typed.WithTypedParameter("t", ParamTypeDateTime(), value)
		for _, request := range []*QueryRequest{convenience, typed} {
			if err := request.Validate(); !errors.Is(err, ErrInvalidDateTimeParameter) {
				t.Fatalf("%T(%v): expected ErrInvalidDateTimeParameter, got %v", value, value, err)
			}
		}
	}
}

func TestDateTimeAndPropertyValueConversions(t *testing.T) {
	parsed, err := ParseDateTimeRFC3339("2025-02-03T04:05:06.123456789Z")
	if err != nil {
		t.Fatal(err)
	}
	if parsed.Millis() != 1738555506123 {
		t.Fatalf("unexpected parsed milliseconds: %d", parsed.Millis())
	}
	formatted, err := parsed.RFC3339()
	if err != nil {
		t.Fatal(err)
	}
	if formatted != "2025-02-03T04:05:06.123Z" {
		t.Fatalf("unexpected RFC3339 value: %s", formatted)
	}
	negative, err := DateTimeFromMillis(-1).RFC3339()
	if err != nil {
		t.Fatal(err)
	}
	if negative != "1969-12-31T23:59:59.999Z" {
		t.Fatalf("unexpected negative timestamp: %s", negative)
	}
	if _, err := ParseDateTimeRFC3339("not-a-timestamp"); err == nil {
		t.Fatal("expected malformed RFC3339 input to fail")
	}

	values := []any{
		nil,
		Null(),
		DateTimeFromMillis(1),
		time.UnixMilli(2),
		"text",
		true,
		int(1),
		int8(2),
		int16(3),
		int32(4),
		int64(5),
		uint(6),
		uint8(7),
		uint16(8),
		uint32(9),
		uint64(10),
		float32(1.25),
		float64(2.5),
		[]byte{0, 127, 255},
		[]int{1, 2},
		[]int64{3, 4},
		[]float64{1.5, 2.5},
		[]float32{3.5, 4.5},
		[]string{"a", "b"},
		[]any{"nested", int64(1)},
		[2]int{11, 12},
		map[string]PropertyValue{"ready": Bool(true)},
		map[string]any{"nested": []any{"value", int64(13)}},
		ObjectFromEntries(Entry("name", "Alice"), Entry("score", 9.5)),
		Array(String("x"), I64(14)),
		F64Array(1.0, 2.0),
		F32Array(3.0, 4.0),
		StringArray("x", "y"),
	}
	for i, value := range values {
		converted, err := PropertyValueOf(value)
		if err != nil {
			t.Fatalf("value %d (%T) failed conversion: %v", i, value, err)
		}
		if _, err := json.Marshal(converted); err != nil {
			t.Fatalf("value %d (%T) failed serialization: %v", i, value, err)
		}
	}

	for name, value := range map[string]any{
		"overflowing uint": uint64(math.MaxInt64) + 1,
		"unsupported":      make(chan int),
		"nested unsupported": map[string]any{
			"bad": make(chan int),
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := PropertyValueOf(value)
			if err == nil {
				t.Fatal("expected conversion to fail")
			}
			if err.Error() == "" || errors.Unwrap(err) == nil && strings.Contains(name, "nested") {
				t.Fatalf("expected contextual conversion error, got %v", err)
			}
		})
	}
	for _, value := range []PropertyValue{F64(math.Inf(1)), F32(float32(math.NaN())), MustPropertyValue(make(chan int))} {
		if _, err := json.Marshal(value); err == nil {
			t.Fatal("expected invalid property value to fail serialization")
		}
	}
}

func TestNonFiniteFloatArraysFailLikeScalars(t *testing.T) {
	// A NaN or ±Inf inside a float slice must be rejected the same way a scalar
	// one is: at Validate() with the parameter path, not later inside
	// encoding/json with "json: unsupported value".
	values := []any{
		[]float64{1, math.NaN()},
		[]float64{math.Inf(-1)},
		[]float32{1, float32(math.Inf(1))},
		F64Array(math.NaN()),
		F32Array(float32(math.NaN())),
	}
	for _, value := range values {
		request := NewReadQueryRequest(Read())
		request.ParamValue("v", value)
		err := request.Validate()
		var pathErr *PathError
		if !errors.As(err, &pathErr) || !strings.Contains(err.Error(), "non-finite float") {
			t.Fatalf("%#v: expected a non-finite float PathError from Validate, got %v", value, err)
		}
		if _, err := json.Marshal(MustPropertyValue(value)); err == nil {
			t.Fatalf("%#v: expected property serialization to fail", value)
		}
	}

	if _, err := json.Marshal(F64Array(1, 2.5)); err != nil {
		t.Fatalf("finite float slice failed: %v", err)
	}
}

func TestExpressionReferenceAndPredicateConversions(t *testing.T) {
	marshaled := []any{
		ExprInput(ExprID()),
		ParamInput("tenant"),
		PropertyInput{},
		NodeIDs(1, 2),
		NodeVar("nodes"),
		NodeParam("node"),
		EdgeID(3),
		EdgeIDs(4, 5),
		EdgeVar("edges"),
		EdgeParam("edge"),
		ExprID(),
		ExprTimestamp(),
		ExprDateTime(),
		ExprVal(1).Add(ExprVal(2)),
		ExprVal(3).Sub(ExprVal(1)),
		ExprVal(2).Mul(ExprVal(4)),
		ExprVal(8).Div(ExprVal(2)),
		ExprVal(9).Mod(ExprVal(4)),
		ExprVal(1).Neg(),
		ExprCase([]WhenThen{{When: PredEq("ready", true), Then: ExprVal("yes")}}, nil),
		BoundLiteral(10),
		BoundExpr(ExprParam("limit")),
	}
	predicates := []Predicate{
		PredNeq("state", "deleted"),
		PredGt("score", 1),
		PredGte("score", ExprParam("min")),
		PredLt("score", 10),
		PredLte("score", ExprParam("max")),
		PredHasKey("name"),
		PredIsNull("deleted_at"),
		PredIsNotNull("created_at"),
		PredStartsWith("name", "A"),
		PredEndsWith("name", "z"),
		PredContains("name", "li"),
		PredContainsExpr("name", ExprParam("needle")),
		PredMatches("name", GrepLiteralParam("needle").CaseInsensitive()),
		PredIsIn("status", []string{"open", "closed"}),
		PredIsIn("status", ExprParam("statuses")),
		PredIsInExpr("status", ExprParam("statuses")),
		PredAnd(PredEq("a", 1), PredEq("b", 2)),
		PredOr(PredEq("a", 1), PredEq("b", 2)),
		PredNot(PredEq("disabled", true)),
		PredCompare(ExprProp("left"), CompareNeq, ExprProp("right")),
		PredBetween("score", 1, 10),
		PredBetween("score", ExprParam("min"), 10),
		SourceNeq("state", "deleted"),
		SourceGt("score", 1),
		SourceGte("score", 1),
		SourceLt("score", 10),
		SourceLte("score", 10),
		SourceHasKey("name"),
		SourceStartsWith("name", "A"),
		SourceEndsWith("name", "z"),
		SourceContains("name", "li"),
		SourceContainsExpr("name", ExprParam("needle")),
		SourceMatches("name", GrepRegex("^A")),
		SourceIsIn("status", []string{"open"}),
		SourceIsInExpr("status", ExprParam("statuses")),
		SourceIsNull("deleted_at"),
		SourceIsNotNull("created_at"),
		SourceAnd(SourceEq("a", 1), SourceEq("b", 2)),
		SourceOr(SourceEq("a", 1), SourceEq("b", 2)),
		SourceNot(SourceEq("disabled", true)),
		SourceCompare(ExprProp("left"), CompareEq, ExprProp("right")),
		SourceBetween("score", 1, 10),
	}
	for _, predicate := range predicates {
		marshaled = append(marshaled, predicate)
	}
	for i, value := range marshaled {
		body, err := json.Marshal(value)
		if err != nil {
			t.Fatalf("value %d (%T) failed serialization: %v", i, value, err)
		}
		if len(body) == 0 {
			t.Fatalf("value %d (%T) serialized to an empty body", i, value)
		}
	}
}

func TestIndexAndTraversalPublicSurfaceSerializes(t *testing.T) {
	indexes := []IndexSpec{
		NodeEqualityIndex("User", "email"),
		NodeUniqueEqualityIndex("User", "email"),
		EdgeEqualityIndex("FOLLOWS", "since"),
		EdgeUniqueEqualityIndex("PAID", "eventId"),
		EdgeRangeIndex("FOLLOWS", "weight"),
		NodeTextIndex("Doc", "body", "tenant_id"),
		EdgeVectorIndex("SIMILAR", "embedding", 3, VectorDistanceEuclidean, "tenant_id"),
		EdgeTextIndex("MENTIONS", "body", "tenant_id"),
		NodeSubstringIndex("Resource", "payload"),
		EdgeSubstringIndex("CALLS", "body"),
		NodeSubstringAllStringsIndex("Resource"),
		EdgeSubstringAllStringsIndex("CALLS"),
	}
	for i, index := range indexes {
		if _, err := json.Marshal(index); err != nil {
			t.Fatalf("index %d failed serialization: %v", i, err)
		}
	}
	for _, substring := range []struct {
		index IndexSpec
		want  string
	}{
		{NodeSubstringIndex("Resource", "payload"), `{"node_substring":{"label":"Resource","source":{"property":"payload"}}}`},
		{EdgeSubstringIndex("CALLS", "body"), `{"edge_substring":{"label":"CALLS","source":{"property":"body"}}}`},
		{NodeSubstringAllStringsIndex("Resource"), `{"node_substring":{"label":"Resource","source":"all_strings"}}`},
		{EdgeSubstringAllStringsIndex("CALLS"), `{"edge_substring":{"label":"CALLS","source":"all_strings"}}`},
	} {
		body, err := json.Marshal(substring.index)
		if err != nil || string(body) != substring.want {
			t.Fatalf("substring index serialized to %s (%v), want %s", body, err, substring.want)
		}
	}
	steps := []Step{
		CreateVectorIndexNodesStep("Doc", "embedding", 3, VectorDistanceCosine),
		CreateVectorIndexEdgesStep("SIMILAR", "embedding", 3, VectorDistanceManhattan),
		CreateTextIndexNodesStep("Doc", "body"),
		CreateTextIndexEdgesStep("MENTIONS", "body"),
	}
	for i, step := range steps {
		if _, err := json.Marshal(step); err != nil {
			t.Fatalf("step %d failed serialization: %v", i, err)
		}
	}

	repeats := []RepeatConfig{
		Repeat(Sub().Out()).WithTimes(2),
		Repeat(Sub().In()).UntilPred(PredEq("ready", true)).EmitAll().WithMaxDepth(4),
		Repeat(Sub().Both()).EmitAfter(),
		Repeat(Sub().Out()).EmitBefore(),
		Repeat(Sub().In()).EmitIf(PredEq("ready", true)),
	}
	for i, repeat := range repeats {
		if _, err := json.Marshal(repeat); err != nil {
			t.Fatalf("repeat %d failed serialization: %v", i, err)
		}
	}

	operationID := "018f0c58-6bc7-7c56-8d3d-9c5f18a0f001"
	tenant := ValueInput("acme")
	traversals := []struct {
		name      string
		traversal *Traversal
	}{
		{"nodes with label predicate", G().NWithLabelWhere("User", SourceGt("age", 18))},
		{"edges with label predicate", G().EWithLabelWhere("FOLLOWS", SourceGt("weight", 0))},
		{"vector nodes", G().VectorSearchNodes("Doc", "embedding", []float64{1, 2, 3}, ExprParam("k"), "acme")},
		{"vector nodes typed", G().VectorSearchNodesWith("Doc", "embedding", ValueInput(F32Array(1, 2, 3)), BoundLiteral(3), &tenant)},
		{"text nodes", G().TextSearchNodes("Doc", "body", ExprParam("query"), 5)},
		{"text nodes typed", G().TextSearchNodesWith("Doc", "body", ParamInput("query"), BoundExpr(ExprParam("k")), &tenant)},
		{"text nodes within", G().NWithLabel("Doc").TextSearchNodesWithin("Doc", "body", "query", 5)},
		{"text nodes within typed", G().NWithLabel("Doc").TextSearchNodesWithinWith("Doc", "body", ParamInput("query"), BoundExpr(ExprParam("k")), &tenant)},
		{"vector edges", G().VectorSearchEdges("SIMILAR", "embedding", []float32{1, 2, 3}, 5)},
		{"vector edges typed", G().VectorSearchEdgesWith("SIMILAR", "embedding", ValueInput(F32Array(1, 2, 3)), BoundLiteral(3), nil)},
		{"text edges", G().TextSearchEdges("MENTIONS", "body", "query", 5)},
		{"text edges typed", G().TextSearchEdgesWith("MENTIONS", "body", ValueInput("query"), BoundLiteral(3), nil)},
		{"text edges within", G().E(AllEdges()).TextSearchEdgesWithin("MENTIONS", "body", "query", 5)},
		{"text edges within typed", G().E(AllEdges()).TextSearchEdgesWithinWith("MENTIONS", "body", ParamInput("query"), BoundExpr(ExprParam("k")), &tenant)},
		{"grep nodes within", G().NWithLabel("Doc").GrepNodesWithin("Doc", "body", GrepRegex("a+"))},
		{"grep edges within", G().E(AllEdges()).GrepEdgesWithin("MENTIONS", "body", GrepLiteralParam("needle").CaseInsensitive())},
		{"hybrid nodes", G().HybridSearchNodes("Doc", VectorArm("embedding", []float32{1, 2, 3}, 5), TextArm("body", "query", 5), 5)},
		{"hybrid edges", G().HybridSearchEdges("MENTIONS", VectorArm("embedding", ExprParam("vector"), 5), TextArm("body", "query", 5), 5, HybridTenant("acme"))},
		{"hybrid nodes within", G().NWithLabel("Doc").HybridSearchNodesWithin("Doc", VectorArm("embedding", []float64{1, 2, 3}, 5), TextArm("body", ParamInput("query"), 5), ExprParam("limit"))},
		{"hybrid edges within", G().E(AllEdges()).HybridSearchEdgesWithin("MENTIONS", VectorArm("embedding", []float32{1, 2, 3}, 5), TextArm("body", "query", 5), 5, HybridRRFK(5))},
		{"in", G().N(NodeID(1)).In("FOLLOWS")},
		{"both", G().N(NodeID(1)).Both()},
		{"out edges", G().N(NodeID(1)).OutE("FOLLOWS")},
		{"in edges", G().N(NodeID(1)).InE()},
		{"both edges", G().N(NodeID(1)).BothE("FOLLOWS")},
		{"out node", G().E(EdgeID(1)).OutN()},
		{"in node", G().E(EdgeID(1)).InN()},
		{"other node", G().E(EdgeID(1)).OtherN()},
		{"has", G().N(AllNodes()).Has("active", true)},
		{"has key", G().N(AllNodes()).HasKey("name")},
		{"dedup", G().N(AllNodes()).Dedup()},
		{"within", G().N(AllNodes()).Within("selected")},
		{"without", G().N(AllNodes()).Without("blocked")},
		{"edge has", G().E(AllEdges()).EdgeHas("weight", ExprParam("weight"))},
		{"edge has label", G().E(AllEdges()).EdgeHasLabel("FOLLOWS")},
		{"skip literal", G().N(AllNodes()).Skip(2)},
		{"skip expression", G().N(AllNodes()).Skip(ExprParam("skip"))},
		{"range literal", G().N(AllNodes()).Range(1, 3)},
		{"range expression", G().N(AllNodes()).Range(ExprParam("start"), ExprParam("end"))},
		{"as", G().N(AllNodes()).As("users")},
		{"store", G().N(AllNodes()).Store("users")},
		{"select", G().N(AllNodes()).Select("users")},
		{"inject", G().Inject("users")},
		{"exists", G().N(AllNodes()).Exists()},
		{"id", G().N(AllNodes()).ID()},
		{"label", G().N(AllNodes()).Label()},
		{"values", G().N(AllNodes()).Values("name", "age")},
		{"value map all", G().N(AllNodes()).ValueMapAll()},
		{"edge properties", G().E(AllEdges()).EdgeProperties()},
		{"add edge", G().N(NodeID(1)).AddE("FOLLOWS", NodeID(2), Props{PropInput("since", ParamInput("since"))})},
		{"set property", G().N(NodeID(1)).SetProperty("name", ExprParam("name"))},
		{"remove property", G().N(NodeID(1)).RemoveProperty("name")},
		{"drop", G().N(NodeID(1)).Drop()},
		{"drop edge", G().N(NodeID(1)).DropEdge(NodeID(2))},
		{"drop labeled edge", G().N(NodeID(1)).DropEdgeLabeled(NodeID(2), "FOLLOWS")},
		{"drop edge by id", G().DropEdgeByID(EdgeID(1))},
		{"order", G().N(AllNodes()).OrderBy("name", OrderAsc)},
		{"orders", G().N(AllNodes()).OrderByMultiple(Ordering{Property: "name", Order: OrderAsc}, Ordering{Property: "age", Order: OrderDesc})},
		{"repeat", G().N(NodeID(1)).Repeat(Repeat(Sub().Out()).WithTimes(2))},
		{"choose", G().N(NodeID(1)).Choose(PredEq("active", true), Sub().Out(), Sub().In())},
		{"coalesce", G().N(NodeID(1)).Coalesce(Sub().Out(), Sub().In())},
		{"group", G().N(AllNodes()).Group("country")},
		{"group count", G().N(AllNodes()).GroupCount("country")},
		{"aggregate", G().N(AllNodes()).AggregateBy(AggregateMean, "score")},
		{"create index", G().CreateIndexIfNotExists(NodeEqualityIndex("User", "email"))},
		{"drop index", G().DropIndex(NodeEqualityIndex("User", "email"))},
		{"get build", G().GetIndexBuild(NodeEqualityIndex("User", "email"))},
		{"get operation", G().GetIndexOperation(operationID)},
		{"retry operation", G().RetryIndexOperation(operationID)},
		{"abort operation", G().AbortIndexOperation(operationID)},
		{"create vector nodes", G().CreateVectorIndexNodes("Doc", "embedding", 3, VectorDistanceCosine)},
		{"create vector edges", G().CreateVectorIndexEdges("SIMILAR", "embedding", 3, VectorDistanceEuclidean)},
		{"create text nodes", G().CreateTextIndexNodes("Doc", "body")},
		{"create text edges", G().CreateTextIndexEdges("MENTIONS", "body")},
		{"fold", G().N(AllNodes()).Fold()},
		{"unfold", G().N(AllNodes()).Unfold()},
		{"path", G().N(NodeID(1)).Path()},
		{"simple path", G().N(NodeID(1)).SimplePath()},
		{"with sack", G().N(NodeID(1)).WithSack(0)},
		{"sack set", G().N(NodeID(1)).SackSet("weight")},
		{"sack add", G().N(NodeID(1)).SackAdd("weight")},
		{"sack get", G().N(NodeID(1)).SackGet()},
	}
	for _, tc := range traversals {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.traversal.Validate(); err != nil {
				t.Fatal(err)
			}
			body, err := json.Marshal(tc.traversal)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(body), `"root"`) {
				t.Fatalf("traversal did not serialize a root: %s", body)
			}
		})
	}
}
