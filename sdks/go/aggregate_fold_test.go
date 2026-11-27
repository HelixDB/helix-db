package helix

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

// A monthly series: count and mean amount per calendar month of 2026, from a
// Case over EpochMillis. Rows whose date is absent or not to the day are
// skipped; earlier dates fall in the "before" bucket.
func ExampleTraversal_AggregateFold() {
	issued := ExprProp("issued_on").EpochMillis()
	january := int64(1767225600000) // 2026-01-01T00:00:00Z
	before := ExprVal("before")
	bucket := ExprCase([]WhenThen{{
		When: PredCompare(issued, CompareGte, ExprVal(january)),
		Then: ExprVal("2026-01"),
	}}, &before)
	group := GroupKeyExpr(bucket)
	fold := G().NWithLabel("Invoice").AggregateFold(FoldSpec{
		Group:     &group,
		Measure:   MeasureProp("amount"),
		Functions: []FoldFn{FoldCount, FoldMean},
		Top:       &FoldTop{By: 0, Desc: true, Limit: 5},
	})
	body, err := json.Marshal(fold)
	fmt.Println(err)
	fmt.Println(strings.Contains(string(body), `"aggregate_fold"`), strings.Contains(string(body), `"epoch_millis"`))
	// Output:
	// <nil>
	// true true
}

func TestAggregateFoldJSONMatchesTheAST(t *testing.T) {
	group := GroupKeyBindingProp("owner", "$id")
	limits := FoldLimits{MaxGroups: 5, MaxDistinct: 6, MaxBytes: 7}
	req := ReadQuery("fold").
		VarAs("fold", G().NWithLabel("Item").Bind("item").AggregateFold(FoldSpec{
			Group:      &group,
			Measure:    MeasureDistinct(Binding("item")),
			Functions:  []FoldFn{FoldCount, FoldSum, FoldMean, FoldMin, FoldMax, FoldVarSamp},
			DistinctOn: []string{"item"},
			Top:        &FoldTop{By: 5, Desc: false, Limit: 3},
			Limits:     &limits,
		})).
		Returning("fold")
	body, err := MarshalRequest(req)
	if err != nil {
		t.Fatal(err)
	}
	var request map[string]any
	if err := json.Unmarshal(body, &request); err != nil {
		t.Fatal(err)
	}
	entries := request["query"].(map[string]any)["read"].(map[string]any)["entries"].([]any)
	node := entries[0].(map[string]any)["query"].(map[string]any)["root"].(map[string]any)["aggregate_fold"].(map[string]any)
	delete(node, "input")
	got, _ := json.Marshal(node)
	want := `{"distinct_on":["item"],"functions":["count","sum","mean","min","max","var_samp"],` +
		`"group":{"binding_prop":{"binding":"owner","prop":"$id"}},` +
		`"limits":{"max_bytes":7,"max_distinct":6,"max_groups":5},` +
		`"measure":{"distinct":{"at":{"binding":"item"}}},"top":{"by":5,"desc":false,"limit":3}}`
	if string(got) != want {
		t.Fatalf("aggregate fold JSON\n got %s\nwant %s", got, want)
	}
}

func TestAggregateFoldOmitsDefaultsAndEncodesEveryKey(t *testing.T) {
	cases := []struct {
		name  string
		group *GroupKey
		meas  FoldMeasure
		want  []string
	}{
		{"element prop", ptr(GroupKeyProp("status")), MeasureProp("amount"), []string{`"group":{"element_prop":"status"}`, `"measure":{"prop":"amount"}`}},
		{"element id", ptr(GroupKeyID()), MeasureBindingProp("b", "v"), []string{`"group":"element_id"`, `"measure":{"binding_prop":{"binding":"b","prop":"v"}}`}},
		{"expr", ptr(GroupKeyExpr(ExprProp("d").EpochMillis())), MeasureExpr(ExprProp("d").EpochMillis()), []string{`"group":{"expr":{"epoch_millis":{"property":"d"}}}`, `"measure":{"expr":{"epoch_millis":{"property":"d"}}}`}},
		{"ungrouped current", nil, MeasureDistinct(CurrentBinding()), []string{`"measure":{"distinct":{"at":"current"}}`}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ast, err := G().N(AllNodes()).AggregateFold(FoldSpec{Group: tc.group, Measure: tc.meas, Functions: []FoldFn{FoldCount}}).MarshalJSON()
			if err != nil {
				t.Fatal(err)
			}
			text := string(ast)
			for _, absent := range []string{"distinct_on", `"top"`, `"limits"`} {
				if strings.Contains(text, absent) {
					t.Fatalf("%s should be omitted: %s", absent, text)
				}
			}
			if tc.group == nil && strings.Contains(text, `"group"`) {
				t.Fatalf("an ungrouped fold has no group: %s", text)
			}
			for _, want := range tc.want {
				if !strings.Contains(text, want) {
					t.Fatalf("missing %s in %s", want, text)
				}
			}
		})
	}
}

func TestDefaultFoldLimitsMatchTheServer(t *testing.T) {
	if got := DefaultFoldLimits(); got != (FoldLimits{MaxGroups: 100_000, MaxDistinct: 2_000_000, MaxBytes: 67_108_864}) {
		t.Fatalf("%+v", got)
	}
}

func TestAggregateFoldRejectsInvalidSpecs(t *testing.T) {
	if err := G().N(AllNodes()).AggregateFold(FoldSpec{Measure: MeasureProp("v")}).Err(); err == nil {
		t.Fatal("a fold without functions must fail")
	}
	spec := FoldSpec{Measure: MeasureProp("v"), Functions: []FoldFn{FoldSum}, Top: &FoldTop{By: 1, Limit: 1}}
	if err := G().N(AllNodes()).AggregateFold(spec).Err(); err == nil {
		t.Fatal("top.by past the functions must fail")
	}
}

func ptr[T any](value T) *T { return &value }
