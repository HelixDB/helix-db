import assert from "node:assert/strict";
import {
  BindingTarget,
  CompareOp,
  DEFAULT_FOLD_LIMITS,
  Expr,
  FoldFn,
  FoldMeasure,
  GroupKey,
  NodeRef,
  Predicate,
  g,
  stringifyJson,
} from "../src/index.js";

function foldNode(traversal: { intoAst(): unknown }) {
  const ast = JSON.parse(stringifyJson(traversal.intoAst())) as { aggregate_fold: Record<string, unknown> };
  const { input, ...fold } = ast.aggregate_fold;
  assert.ok(input);
  return fold;
}

// Every field serializes as the AST.
assert.deepEqual(
  foldNode(
    g()
      .n(NodeRef.all())
      .bind("item")
      .aggregateFold({
        group: GroupKey.bindingProp("owner", "$id"),
        measure: FoldMeasure.distinct(BindingTarget.binding("item")),
        functions: [FoldFn.Count, FoldFn.Sum, FoldFn.Mean, FoldFn.Min, FoldFn.Max, FoldFn.VarSamp],
        distinctOn: ["item"],
        top: { by: 5, desc: false, limit: 3 },
        limits: { max_groups: 5, max_distinct: 6, max_bytes: 7 },
      }),
  ),
  {
    group: { binding_prop: { binding: "owner", prop: "$id" } },
    measure: { distinct: { at: { binding: "item" } } },
    functions: ["count", "sum", "mean", "min", "max", "var_samp"],
    distinct_on: ["item"],
    top: { by: 5, desc: false, limit: 3 },
    limits: { max_groups: 5, max_distinct: 6, max_bytes: 7 },
  },
);

// Defaults are omitted and every key kind encodes.
const day = Expr.prop("d").epochMillis();
for (const [group, measure, groupJson, measureJson] of [
  [GroupKey.prop("status"), FoldMeasure.prop("amount"), { element_prop: "status" }, { prop: "amount" }],
  [GroupKey.elementId(), FoldMeasure.bindingProp("b", "v"), "element_id", { binding_prop: { binding: "b", prop: "v" } }],
  [GroupKey.expr(day), FoldMeasure.expr(day), { expr: { epoch_millis: { property: "d" } } }, { expr: { epoch_millis: { property: "d" } } }],
  [null, FoldMeasure.distinct(BindingTarget.current()), undefined, { distinct: { at: "current" } }],
] as const) {
  const node = foldNode(
    g()
      .n(NodeRef.all())
      .aggregateFold({ group, measure, functions: [FoldFn.Count] }),
  );
  assert.deepEqual(node.group, groupJson);
  assert.deepEqual(node.measure, measureJson);
  for (const omitted of ["distinct_on", "top", "limits"]) assert.ok(!(omitted in node), omitted);
}

assert.deepEqual(DEFAULT_FOLD_LIMITS, { max_groups: 100_000, max_distinct: 2_000_000, max_bytes: 67_108_864 });

// A calendar bucket is a Case over EpochMillis.
const bucket = Expr.case([[Predicate.compare(day, CompareOp.Gte, Expr.val(1_767_225_600_000)), Expr.val("2026-01")]], Expr.val("before"));
assert.ok("case" in (JSON.parse(stringifyJson(GroupKey.expr(bucket))) as { expr: object }).expr);

// Invalid folds are rejected when built.
assert.throws(
  () =>
    g()
      .n(NodeRef.all())
      .aggregateFold({ measure: FoldMeasure.prop("v"), functions: [] }),
  /at least one function/,
);
assert.throws(
  () =>
    g()
      .n(NodeRef.all())
      .aggregateFold({ measure: FoldMeasure.prop("v"), functions: [FoldFn.Sum], top: { by: 1, desc: true, limit: 1 } }),
  /top\.by/,
);
