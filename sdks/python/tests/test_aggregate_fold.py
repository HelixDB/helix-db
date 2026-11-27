from __future__ import annotations

import json
import unittest

from helixdb import (
    BindingTarget,
    CompareOp,
    Expr,
    FoldFn,
    FoldLimits,
    FoldMeasure,
    FoldTop,
    GroupKey,
    NodeRef,
    Predicate,
    g,
    stringify_json,
)


def node_json(traversal):
    ast = traversal.steps[-1].to_ast({"nodes": {"reference": "all"}})
    return json.loads(stringify_json(ast))["aggregate_fold"]


class AggregateFoldTests(unittest.TestCase):
    def test_every_field_serializes_as_the_ast(self) -> None:
        traversal = (
            g()
            .n(NodeRef.all())
            .bind("item")
            .aggregate_fold(
                GroupKey.binding_prop("owner", "$id"),
                FoldMeasure.distinct(BindingTarget.binding("item")),
                [
                    FoldFn.COUNT,
                    FoldFn.SUM,
                    FoldFn.MEAN,
                    FoldFn.MIN,
                    FoldFn.MAX,
                    FoldFn.VAR_SAMP,
                ],
                ["item"],
                FoldTop(by=5, desc=False, limit=3),
                FoldLimits(max_groups=5, max_distinct=6, max_bytes=7),
            )
        )
        self.assertEqual(
            node_json(traversal),
            {
                "input": {"nodes": {"reference": "all"}},
                "group": {"binding_prop": {"binding": "owner", "prop": "$id"}},
                "measure": {"distinct": {"at": {"binding": "item"}}},
                "functions": ["count", "sum", "mean", "min", "max", "var_samp"],
                "distinct_on": ["item"],
                "top": {"by": 5, "desc": False, "limit": 3},
                "limits": {"max_groups": 5, "max_distinct": 6, "max_bytes": 7},
            },
        )

    def test_defaults_are_omitted_and_every_key_kind_encodes(self) -> None:
        day = Expr.prop("d").epoch_millis()
        epoch = {"expr": {"epoch_millis": {"property": "d"}}}
        cases = [
            (
                GroupKey.prop("status"),
                FoldMeasure.prop("amount"),
                {"element_prop": "status"},
                {"prop": "amount"},
            ),
            (
                GroupKey.element_id(),
                FoldMeasure.binding_prop("b", "v"),
                "element_id",
                {"binding_prop": {"binding": "b", "prop": "v"}},
            ),
            (GroupKey.expr(day), FoldMeasure.expr(day), epoch, epoch),
            (
                None,
                FoldMeasure.distinct(BindingTarget.current()),
                None,
                {"distinct": {"at": "current"}},
            ),
        ]
        for group, measure, group_json, measure_json in cases:
            node = node_json(g().n(NodeRef.all()).aggregate_fold(group, measure, [FoldFn.COUNT]))
            self.assertEqual(node.get("group"), group_json)
            self.assertEqual(node["measure"], measure_json)
            for omitted in ("distinct_on", "top", "limits"):
                self.assertNotIn(omitted, node)

    def test_default_limits_match_the_server(self) -> None:
        self.assertEqual(
            FoldLimits().to_json(),
            {"max_groups": 100_000, "max_distinct": 2_000_000, "max_bytes": 64 * 1024 * 1024},
        )

    def test_a_calendar_bucket_is_a_case_over_epoch_millis(self) -> None:
        issued = Expr.prop("issued_on").epoch_millis()
        bucket = Expr.case(
            [
                (
                    Predicate.compare(issued, CompareOp.GTE, Expr.val(1_767_225_600_000)),
                    Expr.val("2026-01"),
                )
            ],
            Expr.val("before"),
        )
        encoded = json.loads(stringify_json(GroupKey.expr(bucket)))
        self.assertIn("case", encoded["expr"])

    def test_invalid_folds_are_rejected_when_built(self) -> None:
        with self.assertRaisesRegex(ValueError, "at least one function"):
            g().n(NodeRef.all()).aggregate_fold(None, FoldMeasure.prop("v"), [])
        with self.assertRaisesRegex(ValueError, "top.by"):
            g().n(NodeRef.all()).aggregate_fold(
                None, FoldMeasure.prop("v"), [FoldFn.SUM], top=FoldTop(by=1, desc=True, limit=1)
            )


if __name__ == "__main__":
    unittest.main()
