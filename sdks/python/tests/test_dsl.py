from __future__ import annotations

import json
import math
import unittest
from dataclasses import FrozenInstanceError
from datetime import datetime, timezone

from helixdb import (
    BatchCondition,
    BindingProjection,
    DateTime,
    EdgeRef,
    Expr,
    GrepPattern,
    HybridTextArm,
    HybridVectorArm,
    IndexSpec,
    NodeRef,
    ParamSchema,
    Predicate,
    Projection,
    PropertyInput,
    PropertyProjection,
    PropertyValue,
    QueryError,
    QueryParamType,
    QueryRequest,
    QueryValue,
    RangeIndexDirection,
    TextAnalyzerKind,
    ReadBatch,
    RepeatConfig,
    SearchConsistency,
    ShortestPathDirection,
    SourcePredicate,
    StreamBound,
    VectorDistanceMetric,
    WhenThen,
    WriteBatch,
    bytes_,
    define_params,
    g,
    i64,
    param,
    parse_index_ddl_receipt,
    parse_index_operation_status,
    read_batch,
    stringify_json,
    structural_json_equal,
    sub,
    write_batch,
)


def parsed(value: object) -> object:
    return json.loads(stringify_json(value))


class EdgeDropTests(unittest.TestCase):
    def test_drop_preserves_element_state(self):
        dropped = g().e([1, 2]).drop()
        self.assertEqual(dropped.state, "edges")
        self.assertEqual(dropped.mode, "write")
        self.assertEqual(g().n(1).drop().state, "nodes")
        self.assertEqual(dropped.into_ast(), {"drop": {"input": g().e([1, 2]).into_ast()}})


class MutationStreamStateTests(unittest.TestCase):
    """The engine returns new edges from add_e and the input rows from property mutations.

    The declared state has to follow, because it picks the node or edge form of later steps.
    """

    def test_add_e_returns_an_edge_stream(self):
        added = g().n(1).add_e("LINKS_TO", 2)
        self.assertEqual(added.state, "edges")
        self.assertEqual(added.mode, "write")
        self.assertEqual(
            list(added.vector_search("LINKS_TO", "embedding", [1, 0], 1).into_ast()),
            ["vector_search_edges_within"],
        )
        self.assertEqual(
            list(added.text_search("LINKS_TO", "note", "graph", 1).into_ast()),
            ["text_search_edges_within"],
        )
        hybrid = added.hybrid_search(
            "LINKS_TO",
            HybridVectorArm.of("embedding", [1, 0], 1),
            HybridTextArm.of("note", "graph", 1),
            1,
        )
        self.assertEqual(hybrid.mode, "write")
        self.assertEqual(list(hybrid.into_ast()), ["hybrid_search_edges_within"])

    def test_property_mutations_preserve_element_state(self):
        for mutate in (
            lambda stream: stream.set_property("rank", 1),
            lambda stream: stream.remove_property("rank"),
        ):
            edges = mutate(g().e(1))
            self.assertEqual(edges.state, "edges")
            self.assertEqual(edges.mode, "write")
            self.assertEqual(
                list(edges.text_search("LINKS_TO", "note", "graph", 1).into_ast()),
                ["text_search_edges_within"],
            )
            nodes = mutate(g().n(1))
            self.assertEqual(nodes.state, "nodes")
            self.assertEqual(nodes.mode, "write")
            self.assertEqual(mutate(g().n(1).add_e("LINKS_TO", 2)).state, "edges")


class DslAstTests(unittest.TestCase):
    def test_parameter_and_batch_states_are_factory_created_and_immutable(self) -> None:
        for constructor, args in [
            (ParamSchema, ("Array",)),
            (QueryParamType, ("Array",)),
            (ReadBatch, ()),
            (WriteBatch, ()),
            (QueryRequest, (read_batch(),)),
        ]:
            with self.assertRaises(TypeError):
                constructor(*args)

        schema = param.array(param.string())
        parameter_type = QueryParamType.array(QueryParamType.string())
        batch = read_batch()
        with self.assertRaises(FrozenInstanceError):
            schema.kind = "Bool"  # type: ignore[misc]
        with self.assertRaises(FrozenInstanceError):
            parameter_type.variant = "Bool"  # type: ignore[misc]
        with self.assertRaises(FrozenInstanceError):
            batch.returns = ("forged",)  # type: ignore[misc]

        with self.assertRaises(TypeError):
            QueryRequest.read(write_batch())  # type: ignore[arg-type]
        with self.assertRaises(TypeError):
            QueryRequest.write(read_batch())  # type: ignore[arg-type]

    def test_atomic_typed_and_explicit_untyped_parameter_states(self) -> None:
        request = (
            QueryRequest.read(read_batch())
            .with_typed_parameter("flag", QueryParamType.bool(), True)
            .with_typed_parameter("count", QueryParamType.i64(), 3)
            .with_typed_parameter("score", QueryParamType.f32(), 1.1)
            .with_typed_parameter("when", QueryParamType.date_time(), "2026-07-28T12:34:56Z")
            .with_typed_parameter(
                "nested",
                QueryParamType.array(QueryParamType.object()),
                [{"ok": True}],
            )
        )
        body = parsed(request)
        self.assertEqual(
            body["parameter_types"],
            {
                "count": "i64",
                "flag": "bool",
                "nested": {"array": "object"},
                "score": "f32",
                "when": "date_time",
            },
        )
        self.assertEqual(body["parameters"]["score"], QueryValue.f32(1.1))
        self.assertEqual(body["parameters"]["when"], "2026-07-28T12:34:56.000Z")

        with self.assertRaises(TypeError):
            request.with_typed_parameter("flag", QueryParamType.bool(), False)
        with self.assertRaises(TypeError):
            QueryRequest.read(read_batch()).with_typed_parameter("flag", QueryParamType.bool(), 1)
        with self.assertRaises(TypeError):
            QueryRequest.read(read_batch()).with_typed_parameter(
                "score", QueryParamType.f64(), math.inf
            )
        with self.assertRaises(TypeError):
            QueryRequest.read(read_batch()).with_typed_parameter(
                "score", QueryParamType.f32(), 1e100
            )
        with self.assertRaises(QueryError):
            QueryRequest.read(read_batch()).with_typed_parameter(
                "bytes", QueryParamType.bytes(), "AQID"
            )
        with self.assertRaises(TypeError):
            QueryRequest.read(read_batch()).with_untyped_parameter(
                "raw", True
            ).with_typed_parameter("typed", QueryParamType.bool(), True)
        with self.assertRaises(TypeError):
            QueryRequest.read(read_batch()).with_typed_parameter(
                "typed", QueryParamType.bool(), True
            ).with_untyped_parameter("raw", True)

    def test_typed_datetime_parameter_accepts_same_values_as_schema(self) -> None:
        millis = 1_776_000_000_000
        expected = DateTime.from_millis(millis).to_rfc3339()
        dt_val = datetime.fromtimestamp(millis / 1000.0, tz=timezone.utc)

        typed = (
            QueryRequest.read(read_batch())
            .with_typed_parameter("t_millis", QueryParamType.date_time(), millis)
            .with_typed_parameter("t_rfc3339", QueryParamType.date_time(), expected)
            .with_typed_parameter("t_datetime", QueryParamType.date_time(), dt_val)
            .with_typed_parameter(
                "t_custom", QueryParamType.date_time(), DateTime.from_millis(millis)
            )
        )
        body = parsed(typed)
        for name in ["t_millis", "t_rfc3339", "t_datetime", "t_custom"]:
            self.assertEqual(body["parameters"][name], expected)

        typed_array = QueryRequest.read(read_batch()).with_typed_parameter(
            "dates",
            QueryParamType.array(QueryParamType.date_time()),
            [millis, expected, dt_val, DateTime.from_millis(millis)],
        )
        body_array = parsed(typed_array)
        self.assertEqual(
            body_array["parameters"]["dates"],
            [expected, expected, expected, expected],
        )

        with self.assertRaises(TypeError):
            QueryRequest.read(read_batch()).with_typed_parameter(
                "bad", QueryParamType.date_time(), True
            )
        with self.assertRaises(TypeError):
            QueryRequest.read(read_batch()).with_typed_parameter(
                "bad", QueryParamType.date_time(), 1.5
            )
        with self.assertRaises(TypeError):
            QueryRequest.read(read_batch()).with_typed_parameter(
                "bad", QueryParamType.date_time(), "not-a-date"
            )

        with self.assertRaises(QueryError) as raised:
            QueryRequest.read(read_batch()).with_typed_parameter(
                "bad_millis", QueryParamType.date_time(), 253_402_300_800_000
            )
        self.assertEqual(raised.exception.kind, "InvalidDateTimeParameter")
        self.assertEqual(raised.exception.millis, 253_402_300_800_000)
        self.assertIn("bad_millis", raised.exception.path)

    def test_typed_object_fields_normalize_and_declare_each_field(self) -> None:
        rows = define_params(
            {
                "rows": param.array(
                    param.object(
                        {
                            "email": param.string(),
                            "at": param.date_time(),
                            "audit": param.object(
                                {"seen_at": param.date_time(), "note": param.value()}
                            ),
                        }
                    )
                )
            }
        )
        body = parsed(
            write_batch().to_query_request(
                rows,
                {
                    "rows": [
                        {
                            "email": "a@example.com",
                            "at": "2026-06-01T05:00:00+09:00",
                            "audit": {"seen_at": DateTime.from_millis(0), "note": None},
                        },
                        {
                            "email": "b@example.com",
                            "at": 1_000,
                            "audit": {"seen_at": "2026-06-01T00:00:00.250Z", "note": "text"},
                        },
                    ]
                },
            )
        )
        self.assertEqual(
            body["parameter_types"],
            {
                "rows": {
                    "array": {
                        "object": {
                            "email": "string",
                            "at": "date_time",
                            "audit": {"object": {"seen_at": "date_time", "note": "value"}},
                        }
                    }
                }
            },
        )
        self.assertEqual(
            body["parameters"]["rows"],
            [
                {
                    "email": "a@example.com",
                    "at": "2026-05-31T20:00:00.000Z",
                    "audit": {"seen_at": "1970-01-01T00:00:00.000Z", "note": None},
                },
                {
                    "email": "b@example.com",
                    "at": "1970-01-01T00:00:01.000Z",
                    "audit": {"seen_at": "2026-06-01T00:00:00.250Z", "note": "text"},
                },
            ],
        )

        valid = {
            "email": "a@example.com",
            "at": "2026-06-01T00:00:00Z",
            "audit": {"seen_at": "2026-06-01T00:00:00Z", "note": 1},
        }

        def build(row: object) -> None:
            write_batch().to_query_request(rows, {"rows": [row]})

        for row, message in [
            ({**valid, "at": "2026-06-01"}, ""),
            ({**valid, "at": None}, ""),
            (
                {key: value for key, value in valid.items() if key != "at"},
                "parameter 'rows[0]' fields do not match its declared fields "
                "(missing: ['at'], undeclared: [])",
            ),
            ({**valid, "createdAt": "2026-06-01T00:00:00Z"}, "undeclared: ['createdAt']"),
            ({**valid, "audit": {"seen_at": "2026-06-01T00:00:00Z"}}, "'rows[0].audit'"),
            ("not an object", "'rows[0]' must be object"),
        ]:
            with self.subTest(row=row):
                with self.assertRaises((TypeError, QueryError)) as raised:
                    build(row)
                self.assertIn(message, str(raised.exception))

        typed_rows = QueryParamType.array(
            QueryParamType.object({"at": QueryParamType.date_time(), "n": QueryParamType.i64()})
        )
        self.assertEqual(parsed(typed_rows), {"array": {"object": {"at": "date_time", "n": "i64"}}})
        self.assertEqual(typed_rows.inner.variant, "Record")
        self.assertEqual(list(typed_rows.inner.fields), ["at", "n"])
        typed = QueryRequest.write(write_batch()).with_typed_parameter(
            "rows", typed_rows, [{"at": "2026-06-01T05:00:00+09:00", "n": 1}]
        )
        self.assertEqual(
            parsed(typed)["parameters"], {"rows": [{"at": "2026-05-31T20:00:00.000Z", "n": 1}]}
        )
        with self.assertRaises(TypeError):
            QueryRequest.write(write_batch()).with_typed_parameter(
                "rows", typed_rows, [{"at": "nope", "n": 1}]
            )
        with self.assertRaisesRegex(TypeError, r"missing: \['n'\]"):
            QueryRequest.write(write_batch()).with_typed_parameter(
                "rows", typed_rows, [{"at": "2026-06-01T00:00:00Z"}]
            )
        for invalid in [{}, {"at": "date_time"}, ["at"]]:
            with self.subTest(invalid=invalid):
                with self.assertRaises(TypeError):
                    QueryParamType.object(invalid)  # type: ignore[arg-type]
                with self.assertRaises(TypeError):
                    param.object(invalid)  # type: ignore[arg-type]
        for invalid in [
            {"": QueryParamType.string()},
            {"at": QueryParamType.date_time(), "": QueryParamType.string()},
        ]:
            with self.subTest(invalid=invalid):
                with self.assertRaisesRegex(TypeError, "field name must not be empty"):
                    QueryParamType.object(invalid)
        with self.assertRaisesRegex(TypeError, "field name must not be empty"):
            param.object({"at": param.date_time(), "": param.string()})
        with self.assertRaises(TypeError):
            param.object(param.string())  # type: ignore[arg-type]
        self.assertEqual(parsed(QueryParamType.object()), "object")
        self.assertEqual(parsed(param.object()), "object")
        with self.assertRaises(FrozenInstanceError):
            typed_rows.inner.fields = {}  # type: ignore[misc]
        with self.assertRaises(TypeError):
            typed_rows.inner.fields["x"] = QueryParamType.i64()  # type: ignore[index]
        # Field-declared types hash like every other type, by value.
        same_rows = QueryParamType.array(
            QueryParamType.object({"n": QueryParamType.i64(), "at": QueryParamType.date_time()})
        )
        self.assertEqual(hash(typed_rows), hash(same_rows))
        self.assertEqual(len({typed_rows, same_rows, QueryParamType.object()}), 2)
        schema = param.array(param.object({"at": param.date_time()}))
        self.assertEqual({schema: 1}[param.array(param.object({"at": param.date_time()}))], 1)

    def test_nullable_fields_accept_none_or_their_inner_type(self) -> None:
        # The bulk-seed pattern with an optional datetime column.
        rows = define_params(
            {
                "data": param.array(
                    param.object(
                        {"name": param.string(), "deleted_at": param.nullable(param.date_time())}
                    )
                )
            }
        )
        body = parsed(
            write_batch().to_query_request(
                rows,
                {
                    "data": [
                        {"name": "Ada", "deleted_at": None},
                        {"name": "Grace", "deleted_at": "2026-06-01T05:00:00+09:00"},
                    ]
                },
            )
        )
        self.assertEqual(
            body["parameter_types"],
            {
                "data": {
                    "array": {"object": {"name": "string", "deleted_at": {"nullable": "date_time"}}}
                }
            },
        )
        self.assertEqual(
            body["parameters"]["data"],
            [
                {"name": "Ada", "deleted_at": None},
                {"name": "Grace", "deleted_at": "2026-05-31T20:00:00.000Z"},
            ],
        )
        # A nullable field may be omitted and stays absent, as the server keeps
        # it; a field that is not nullable must be present, an undeclared one
        # is rejected, and a set value is still checked.
        omitted = parsed(
            write_batch().to_query_request(
                rows,
                {
                    "data": [
                        {"name": "Ada"},
                        {"name": "Grace", "deleted_at": "2026-06-01T05:00:00+09:00"},
                    ]
                },
            )
        )
        self.assertEqual(
            omitted["parameters"]["data"],
            [{"name": "Ada"}, {"name": "Grace", "deleted_at": "2026-05-31T20:00:00.000Z"}],
        )
        with self.assertRaisesRegex(TypeError, r"missing: \['name'\], undeclared: \[\]"):
            write_batch().to_query_request(rows, {"data": [{"deleted_at": None}]})
        with self.assertRaisesRegex(TypeError, r"missing: \[\], undeclared: \['note'\]"):
            write_batch().to_query_request(rows, {"data": [{"name": "Ada", "note": 1}]})
        optional_rows = QueryParamType.array(
            QueryParamType.object(
                {
                    "at": QueryParamType.nullable(QueryParamType.date_time()),
                    "n": QueryParamType.i64(),
                }
            )
        )
        self.assertEqual(
            parsed(
                QueryRequest.write(write_batch()).with_typed_parameter(
                    "rows", optional_rows, [{"n": 1}, {"at": None, "n": 2}]
                )
            )["parameters"],
            {"rows": [{"n": 1}, {"at": None, "n": 2}]},
        )
        with self.assertRaisesRegex(TypeError, r"missing: \['n'\]"):
            QueryRequest.write(write_batch()).with_typed_parameter(
                "rows", optional_rows, [{"at": None}]
            )
        with self.assertRaises((TypeError, QueryError)):
            write_batch().to_query_request(
                rows, {"data": [{"name": "Ada", "deleted_at": "2026-06-01"}]}
            )

        # With several bad fields, the first in name order is reported, as the
        # server and every other SDK report it, whatever the declared order.
        with self.assertRaisesRegex(TypeError, r"parameter 'row\.a' must be string"):
            QueryRequest.read(read_batch()).with_typed_parameter(
                "row",
                QueryParamType.object({"z": QueryParamType.string(), "a": QueryParamType.string()}),
                {"z": 1, "a": 1},
            )
        with self.assertRaisesRegex(TypeError, r"parameter 'row\.a' must be string"):
            read_batch().to_query_request(
                define_params({"row": param.object({"z": param.string(), "a": param.string()})}),
                {"row": {"z": 1, "a": 1}},
            )

        nullable = QueryParamType.nullable(QueryParamType.date_time())
        self.assertEqual(parsed(nullable), {"nullable": "date_time"})
        self.assertEqual(nullable.inner, QueryParamType.date_time())
        self.assertEqual(param.nullable(param.i64()).to_json(), {"nullable": "i64"})
        typed = (
            QueryRequest.read(read_batch())
            .with_typed_parameter("a", nullable, None)
            .with_typed_parameter(
                "b", QueryParamType.array(nullable), [None, "2026-06-01T05:00:00+09:00"]
            )
        )
        self.assertEqual(
            parsed(typed)["parameters"], {"a": None, "b": [None, "2026-05-31T20:00:00.000Z"]}
        )
        with self.assertRaises((TypeError, QueryError)):
            QueryRequest.read(read_batch()).with_typed_parameter("a", nullable, "2026-06-01")

    def test_index_lifecycle_response_decoders_are_strict_and_additive(self) -> None:
        operation_id = "018f0c58-6bc7-7c56-8d3d-9c5f18a0f001"
        receipt = parse_index_ddl_receipt(
            {
                "kind": "accepted",
                "operation_id": operation_id,
                "index_id": "42",
                "generation": "3",
                "future": True,
            }
        )
        self.assertEqual(receipt.kind, "accepted")
        status = parse_index_operation_status(
            {
                "status": "blocked",
                "operation_id": operation_id,
                "index_id": "42",
                "generation": "3",
                "operation_kind": "build",
                "family": "secondary",
                "stage": "scan",
                "attempt": 2,
                "progress": {
                    "entities": "9",
                    "input_bytes": "10",
                    "output_operations": "11",
                    "output_bytes": "12",
                    "future": True,
                },
                "blocker_code": "uniqueness_violation",
                "future": True,
            }
        )
        self.assertEqual(status.status, "blocked")
        # What a server reports of an in-memory vector build, in fields this
        # SDK does not model.
        status = parse_index_operation_status(
            {
                "status": "running",
                "operation_id": operation_id,
                "index_id": "42",
                "generation": "3",
                "operation_kind": "build",
                "family": "vector",
                "stage": "scan",
                "attempt": 0,
                "progress": {
                    "entities": "0",
                    "input_bytes": "0",
                    "output_operations": "0",
                    "output_bytes": "0",
                },
                "vector_build_path": {"path": "bulk"},
                "vector_bulk_build": {
                    "bulk_attempt": 2,
                    "bulk_attempt_limit": 3,
                    "phase": "reading",
                    "members_read": "4",
                    "members": "10",
                },
            }
        )
        self.assertEqual(status.status, "running")
        for family, stage in (
            ("vector", "validate_legacy_physical"),
            ("text", "validate_manifests"),
            ("substring", "scan_partitions"),
        ):
            status = parse_index_operation_status(
                {
                    "status": "queued",
                    "operation_id": operation_id,
                    "index_id": "42",
                    "generation": "3",
                    "operation_kind": "build",
                    "family": family,
                    "stage": stage,
                    "attempt": 0,
                    "progress": {
                        "entities": "0",
                        "input_bytes": "0",
                        "output_operations": "0",
                        "output_bytes": "0",
                    },
                }
            )
            self.assertEqual(status.common.stage, stage)
        with self.assertRaises(ValueError):
            parse_index_operation_status(
                {
                    "status": "queued",
                    "operation_id": operation_id,
                    "index_id": "42",
                    "generation": "3",
                    "operation_kind": "build",
                    "family": "text",
                    "stage": "await_upload",
                    "attempt": 0,
                    "progress": {
                        "entities": "0",
                        "input_bytes": "0",
                        "output_operations": "0",
                        "output_bytes": "0",
                    },
                }
            )
        with self.assertRaises(ValueError):
            parse_index_ddl_receipt({"kind": "future"})
        with self.assertRaises(ValueError):
            parse_index_operation_status(
                {
                    "status": "queued",
                    "operation_id": operation_id.upper(),
                    "index_id": "42",
                    "generation": "3",
                    "operation_kind": "build",
                    "family": "secondary",
                    "stage": "scan",
                    "attempt": 0,
                    "progress": {
                        "entities": "0",
                        "input_bytes": "0",
                        "output_operations": "0",
                        "output_bytes": "0",
                    },
                }
            )

    def test_values_exprs_and_predicates_use_ast_shape(self) -> None:
        self.assertTrue(
            structural_json_equal(b'{"n":9223372036854775807}', b'{"n":9223372036854775807}')
        )
        self.assertEqual(parsed(PropertyValue.null()), "null")
        self.assertEqual(parsed(PropertyValue.bytes(bytes([0, 255]))), {"bytes": [0, 255]})
        self.assertEqual(
            parsed(PropertyValue.from_value(bytes_(bytearray([0, 255])))),
            {"bytes": [0, 255]},
        )
        for value in (-1, 1.5, 256, "7", True):
            with self.assertRaisesRegex(
                TypeError, "byte at index 0 must be an integer from 0 to 255"
            ):
                PropertyValue.bytes([value])
            with self.assertRaisesRegex(
                TypeError, "byte at index 0 must be an integer from 0 to 255"
            ):
                PropertyValue.from_value(bytes_([value]))
        self.assertEqual(parsed(PropertyInput.param("limit")), {"expr": {"param": "limit"}})
        self.assertEqual(parsed(NodeRef.param("node_ids")), {"param": "node_ids"})
        self.assertEqual(
            parsed(QueryParamType.array(QueryParamType.array(QueryParamType.f64()))),
            {"array": {"array": "f64"}},
        )
        self.assertEqual(PropertyValue.string("x").as_str(), "x")
        i64_min = -(1 << 63)
        i64_max = (1 << 63) - 1
        for value in (i64_min, i64_max):
            self.assertEqual(parsed(PropertyValue.i64(value)), {"i64": value})
            self.assertEqual(parsed(PropertyValue.from_value(i64(value))), {"i64": value})
            self.assertEqual(QueryValue.i64(value), value)
            QueryRequest.read(read_batch()).with_untyped_parameter("value", value)
        for value in (i64_min - 1, i64_max + 1):
            with self.assertRaisesRegex(TypeError, "signed 64-bit range"):
                i64(value)
            with self.assertRaisesRegex(TypeError, "signed 64-bit range"):
                PropertyValue.i64(value)
            with self.assertRaisesRegex(TypeError, "signed 64-bit range"):
                PropertyValue.i64_array([value])
            with self.assertRaisesRegex(TypeError, "signed 64-bit range"):
                QueryValue.i64(value)
            with self.assertRaisesRegex(TypeError, "signed 64-bit range"):
                QueryRequest.read(read_batch()).with_typed_parameter(
                    "value", QueryParamType.i64(), value
                )
            with self.assertRaisesRegex(TypeError, "signed 64-bit range"):
                read_batch().to_query_json(define_params({"value": param.i64()}), {"value": value})
            # The server reads an integer past i64 as a float, so JSON-shaped params refuse it too.
            with self.assertRaisesRegex(TypeError, "signed 64-bit range"):
                QueryRequest.read(read_batch()).with_untyped_parameter("value", value)
            with self.assertRaisesRegex(TypeError, "signed 64-bit range"):
                QueryRequest.read(read_batch()).with_typed_parameter(
                    "value", QueryParamType.value(), value
                )
            with self.assertRaisesRegex(TypeError, "signed 64-bit range"):
                QueryRequest.read(read_batch()).with_typed_parameter(
                    "value", QueryParamType.object(), {"nested": [value]}
                )
        self.assertEqual(
            DateTime.parse_rfc3339("1969-12-31T23:59:59.999-00:00").to_rfc3339(),
            "1969-12-31T23:59:59.999Z",
        )
        self.assertEqual(
            DateTime.parse_rfc3339("2026-04-05t12:34:56z").to_rfc3339(),
            "2026-04-05T12:34:56.000Z",
        )
        # Any fraction length is valid RFC3339 (Go and chrono emit nanoseconds); Python 3.10's
        # fromisoformat only takes 3 or 6 digits on its own.
        for text, expected in (
            ("2024-01-01T00:00:00.5Z", "2024-01-01T00:00:00.500Z"),
            ("2024-01-01T00:00:00.12Z", "2024-01-01T00:00:00.120Z"),
            ("2024-01-01T00:00:00.1234Z", "2024-01-01T00:00:00.123Z"),
            ("2024-01-01T00:00:00.123456789Z", "2024-01-01T00:00:00.123Z"),
            ("1969-12-31T23:59:59.9999999+00:00", "1969-12-31T23:59:59.999Z"),
        ):
            with self.subTest(text=text):
                self.assertEqual(DateTime.parse_rfc3339(text).to_rfc3339(), expected)
        self.assertEqual(
            json.loads(
                QueryRequest.read(read_batch())
                .with_typed_parameter(
                    "at", QueryParamType.date_time(), "2024-01-01T00:00:00.123456789Z"
                )
                .to_json_string()
            )["parameters"]["at"],
            "2024-01-01T00:00:00.123Z",
        )
        self.assertEqual(
            DateTime.parse_rfc3339("2026-04-05T12:34:56+23:59").to_rfc3339(),
            "2026-04-04T12:35:56.000Z",
        )
        self.assertEqual(
            DateTime.parse_rfc3339("2026-04-05T12:34:56-23:59").to_rfc3339(),
            "2026-04-06T12:33:56.000Z",
        )
        for value in [
            "2026-04-05",
            "2026-04-05T12:34:56",
            "2026-04-05T12:34:56+00:60",
            "2026-04-05T12:34:56-00:60",
            "2026-04-05T12:34:56+24:00",
            "2026-04-05T12:34:56-24:00",
        ]:
            with self.assertRaisesRegex(TypeError, "invalid RFC3339 datetime"):
                DateTime.parse_rfc3339(value)

        # Python datetimes cover years 1 through 9999. The edges render exactly, and
        # the first millisecond past either edge is the SDK's datetime QueryError.
        self.assertEqual(
            DateTime.from_millis(253_402_300_799_999).to_rfc3339(), "9999-12-31T23:59:59.999Z"
        )
        self.assertEqual(
            DateTime.from_millis(-62_135_596_800_000).to_rfc3339(), "0001-01-01T00:00:00.000Z"
        )
        self.assertEqual(
            DateTime.from_millis(-29_776_524_133_441).to_rfc3339(), "1026-06-03T07:17:46.559Z"
        )
        for millis in [253_402_300_800_000, -62_135_596_800_001]:
            with self.assertRaises(QueryError) as raised:
                DateTime.from_millis(millis).to_rfc3339()
            self.assertEqual(raised.exception.kind, "InvalidDateTimeParameter")
            self.assertEqual(raised.exception.millis, millis)
            with self.assertRaises(QueryError):
                read_batch().to_query_json(
                    define_params({"at": param.date_time()}), {"at": DateTime.from_millis(millis)}
                )

        self.assertEqual(
            parsed(Expr.prop("a").add(Expr.val(1)).neg()),
            {
                "neg": {
                    "expr": {"add": {"left": {"property": "a"}, "right": {"constant": {"i64": 1}}}}
                }
            },
        )
        self.assertEqual(
            parsed(
                Expr.case(
                    [WhenThen(Predicate.is_not_null("email"), Expr.prop("email"))],
                    Expr.val("missing"),
                )
            ),
            {
                "case": {
                    "when_then": [
                        {
                            "when": {"is_not_null": {"property": "email"}},
                            "then": {"property": "email"},
                        }
                    ],
                    "else_expr": {"constant": {"string": "missing"}},
                }
            },
        )
        self.assertEqual(
            parsed(Predicate.eq("username", Expr.param("name"))),
            {"eq": {"left": {"property": "username"}, "right": {"param": "name"}}},
        )
        self.assertEqual(
            parsed(
                SourcePredicate.or_(
                    [SourcePredicate.has_key("name"), SourcePredicate.starts_with("name", "A")]
                )
            ),
            {
                "or": {
                    "predicates": [
                        {"has_key": {"property": "name"}},
                        {
                            "starts_with": {
                                "value": {"property": "name"},
                                "prefix": {"constant": {"string": "A"}},
                            }
                        },
                    ]
                }
            },
        )

    def test_row_binding_projection_ast_shape(self) -> None:
        traversal = (
            g()
            .n_with_label("Service")
            .bind("service")
            .optional(sub().in_("CREATES").bind("deployment"))
            .union([sub().in_("MANAGES").bind("owner"), sub().out("ROUTES_TO").bind("workload")])
            .project_distinct_bindings(
                [
                    BindingProjection.binding("service", "$id", "service_id"),
                    BindingProjection.current("$id", "current_id"),
                    BindingProjection.coalesce(
                        [
                            BindingProjection.binding_ref("deployment", "$id"),
                            BindingProjection.binding_ref("owner", "$id"),
                            BindingProjection.binding_ref("workload", "$id"),
                        ],
                        "workload_id",
                    ),
                ]
            )
        )
        root = parsed(traversal)["root"]
        self.assertTrue(traversal.has_terminal())
        self.assertEqual(root["project_bindings"]["distinct"], True)
        self.assertEqual(
            root["project_bindings"]["projections"][0],
            {
                "property": {
                    "target": {"binding": "service"},
                    "source": "$id",
                    "alias": "service_id",
                }
            },
        )
        self.assertEqual(
            root["project_bindings"]["projections"][1],
            {"property": {"target": "current", "source": "$id", "alias": "current_id"}},
        )
        self.assertEqual(
            root["project_bindings"]["projections"][2],
            {
                "coalesce": {
                    "refs": [
                        {"target": {"binding": "deployment"}, "source": "$id"},
                        {"target": {"binding": "owner"}, "source": "$id"},
                        {"target": {"binding": "workload"}, "source": "$id"},
                    ],
                    "alias": "workload_id",
                }
            },
        )

    def test_row_binding_builders_reject_invalid_contracts(self) -> None:
        with self.assertRaises(ValueError):
            g().n_with_label("Service").bind("")
        with self.assertRaises(ValueError):
            BindingProjection.binding("service", "$id", "")
        with self.assertRaises(ValueError):
            BindingProjection.coalesce([], "workload_id")
        with self.assertRaises(ValueError):
            g().n_with_label("Service").project_bindings([])

    def test_datetime_millis_are_exact_for_millisecond_inputs(self) -> None:
        # Binary floating point cannot hold these instants in seconds exactly, so
        # `timestamp() * 1000` lands just below the millisecond and truncates.
        for text, millis in [
            ("2004-08-03T14:44:13.199Z", 1_091_544_253_199),
            ("1987-05-10T10:40:21.915Z", 547_641_621_915),
            ("2039-01-12T23:59:04.595Z", 2_178_489_544_595),
        ]:
            self.assertEqual(DateTime.parse_rfc3339(text).millis(), millis)
            self.assertEqual(DateTime.parse_rfc3339(text).to_rfc3339(), text)
            self.assertEqual(
                DateTime.from_datetime(
                    datetime.fromisoformat(text.replace("Z", "+00:00"))
                ).millis(),
                millis,
            )
        self.assertEqual(
            DateTime.from_datetime(
                datetime(1969, 12, 31, 23, 59, 59, 999_500, tzinfo=timezone.utc)
            ).millis(),
            -1,
        )

    def test_batches_emit_entries_and_nested_roots(self) -> None:
        read = (
            read_batch()
            .var_as("user", g().n_where(SourcePredicate.eq("username", "alice")))
            .var_as("friends", g().n(NodeRef.var("user")).out("FOLLOWS").dedup().limit(100))
            .returning(["user", "friends"])
        )
        self.assertEqual(
            parsed(read),
            {
                "entries": [
                    {
                        "query": {
                            "name": "user",
                            "root": {
                                "nodes_where": {
                                    "predicate": {
                                        "eq": {
                                            "left": {"property": "username"},
                                            "right": {"constant": {"string": "alice"}},
                                        }
                                    }
                                }
                            },
                        }
                    },
                    {
                        "query": {
                            "name": "friends",
                            "root": {
                                "limit": {
                                    "input": {
                                        "dedup": {
                                            "input": {
                                                "out": {
                                                    "input": {
                                                        "nodes": {"reference": {"var": "user"}}
                                                    },
                                                    "label": "FOLLOWS",
                                                }
                                            }
                                        }
                                    },
                                    "count": {"literal": 100},
                                }
                            },
                        }
                    },
                ],
                "returns": ["user", "friends"],
            },
        )

        conditional = (
            read_batch()
            .var_as("user", g().n_with_label("User"))
            .var_as_if(
                "posts",
                BatchCondition.var_not_empty("user"),
                g().n(NodeRef.var("user")).out("POSTED"),
            )
        )
        self.assertEqual(
            parsed(conditional)["entries"][1]["query"]["condition"], {"var_not_empty": "user"}
        )

        shortest_path = (
            read_batch()
            .var_as(
                "path",
                g().shortest_path(
                    NodeRef.id(1),
                    NodeRef.param("target"),
                    5,
                    label="FOLLOWS",
                    direction=ShortestPathDirection.BOTH,
                ),
            )
            .returning(["path"])
        )
        self.assertEqual(
            parsed(shortest_path)["entries"][0]["query"]["root"],
            {
                "shortest_path": {
                    "source": {"ids": [1]},
                    "target": {"param": "target"},
                    "label": "FOLLOWS",
                    "direction": "both",
                    "max_depth": 5,
                }
            },
        )

    def test_writes_searches_indexes_and_nested_properties(self) -> None:
        write = (
            write_batch()
            .var_as("alice", g().add_n("User", {"name": "Alice", "tier": "pro"}))
            .var_as(
                "linked",
                g()
                .n(NodeRef.var("alice"))
                .add_e("FOLLOWS", NodeRef.var("bob"), {"since": "2026-01-01"})
                .count(),
            )
            .returning(["alice", "linked"])
        )
        write_json = parsed(write)
        self.assertEqual(write_json["entries"][0]["query"]["root"]["add_n"]["label"], "User")
        self.assertEqual(
            write_json["entries"][0]["query"]["root"]["add_n"]["properties"][0],
            ["name", {"value": {"string": "Alice"}}],
        )

        vector = read_batch().var_as(
            "hits",
            g()
            .vector_search_nodes("Doc", "embedding", [1, 0, 0], 5)
            .project([PropertyProjection.renamed("$id", "doc_id")]),
        )
        self.assertEqual(
            parsed(vector)["entries"][0]["query"]["root"]["project"]["input"][
                "vector_search_nodes"
            ],
            {
                "label": "Doc",
                "property": "embedding",
                "query_vector": {"value": {"f32_array": [1, 0, 0]}},
                "k": {"literal": 5},
            },
        )

        restricted_vector = read_batch().var_as(
            "hits",
            g().n_with_label("Doc").vector_search("Doc", "embedding", [1, 0, 0], 5),
        )
        self.assertEqual(
            parsed(restricted_vector)["entries"][0]["query"]["root"]["vector_search_nodes_within"],
            {
                "input": {
                    "nodes_where": {
                        "predicate": {
                            "eq": {
                                "left": {"property": "$label"},
                                "right": {"constant": {"string": "Doc"}},
                            }
                        }
                    }
                },
                "label": "Doc",
                "property": "embedding",
                "query_vector": {"value": {"f32_array": [1, 0, 0]}},
                "k": {"literal": 5},
            },
        )

        restricted_text = read_batch().var_as(
            "hits",
            g().n_with_label("Doc").text_search("Doc", "body", "graph", 5),
        )
        self.assertEqual(
            parsed(restricted_text)["entries"][0]["query"]["root"]["text_search_nodes_within"],
            {
                "input": {
                    "nodes_where": {
                        "predicate": {
                            "eq": {
                                "left": {"property": "$label"},
                                "right": {"constant": {"string": "Doc"}},
                            }
                        }
                    }
                },
                "label": "Doc",
                "property": "body",
                "query_text": {"value": {"string": "graph"}},
                "k": {"literal": 5},
            },
        )

        restricted_text_edges = read_batch().var_as(
            "hits",
            g()
            .e(EdgeRef.all())
            .text_search_with(
                "MENTIONS",
                "body",
                PropertyInput.param("query"),
                Expr.param("limit"),
                PropertyInput.param("tenant"),
            ),
        )
        restricted_text_edges_root = parsed(restricted_text_edges)["entries"][0]["query"]["root"][
            "text_search_edges_within"
        ]
        self.assertEqual(restricted_text_edges_root["query_text"], {"expr": {"param": "query"}})
        self.assertEqual(restricted_text_edges_root["k"], {"expr": {"param": "limit"}})
        self.assertEqual(restricted_text_edges_root["tenant_value"], {"expr": {"param": "tenant"}})
        self.assertIn("edges", restricted_text_edges_root["input"])

        with self.assertRaisesRegex(TypeError, "node or edge traversal"):
            g().n(NodeRef.all()).count().text_search("Doc", "body", "graph", 5)

        grep_nodes = read_batch().var_as(
            "hits",
            g().n(NodeRef.ids([1, 2])).grep("Paragraph", "text", GrepPattern.regex(r"NCT\d{8}")),
        )
        self.assertEqual(
            stringify_json(parsed(grep_nodes)["entries"][0]["query"]["root"]),
            r'{"grep_nodes_within":{"input":{"nodes":{"reference":{"ids":[1,2]}}},'
            r'"label":"Paragraph","property":"text","pattern":{"regex":{"text":'
            r'{"value":{"string":"NCT\\d{8}"}},"case_insensitive":false}}}}',
        )
        grep_edges_root = parsed(
            read_batch().var_as(
                "hits",
                g()
                .e(EdgeRef.ids([7]))
                .grep("CITES", "note", GrepPattern.literal_param("p").case_insensitive()),
            )
        )["entries"][0]["query"]["root"]["grep_edges_within"]
        self.assertEqual(
            grep_edges_root["pattern"],
            {"literal": {"text": {"expr": {"param": "p"}}, "case_insensitive": True}},
        )
        self.assertIn("edges", grep_edges_root["input"])
        self.assertEqual(
            parsed(GrepPattern.regex_param("p")),
            {"regex": {"text": {"expr": {"param": "p"}}, "case_insensitive": False}},
        )
        with self.assertRaises(FrozenInstanceError):
            GrepPattern.literal("x").case_insensitive_value = True  # type: ignore[misc]
        with self.assertRaisesRegex(TypeError, "node or edge traversal"):
            g().n(NodeRef.all()).count().grep("Doc", "body", GrepPattern.literal("x"))

        self.assertEqual(
            stringify_json(
                Predicate.matches("text", GrepPattern.literal_param("p").case_insensitive())
            ),
            '{"matches":{"value":{"property":"text"},"pattern":{"literal":{"text":'
            '{"expr":{"param":"p"}},"case_insensitive":true}}}}',
        )
        source_matches = read_batch().var_as(
            "hits",
            g().n_where(SourcePredicate.matches("text", GrepPattern.regex(r"rs\d+"))).count(),
        )
        self.assertEqual(
            parsed(source_matches)["entries"][0]["query"]["root"]["count"]["input"],
            {
                "nodes_where": {
                    "predicate": {
                        "matches": {
                            "value": {"property": "text"},
                            "pattern": {
                                "regex": {
                                    "text": {"value": {"string": r"rs\d+"}},
                                    "case_insensitive": False,
                                }
                            },
                        }
                    }
                }
            },
        )

        nested = (
            write_batch()
            .var_as(
                "updated",
                g()
                .add_n("User", {"metadata": {"externalID": "some_id", "score": 20}})
                .set_property("metadata", PropertyInput.param("metadata"))
                .value_map(["metadata.externalID"]),
            )
            .returning(["updated"])
        )
        root = parsed(nested)["entries"][0]["query"]["root"]
        self.assertEqual(root["value_map"]["properties"], ["metadata.externalID"])
        self.assertEqual(
            root["value_map"]["input"]["set_property"]["value"], {"expr": {"param": "metadata"}}
        )

        index = write_batch().var_as(
            "idx",
            g().create_vector_index_nodes(
                "Doc", "embedding", 3, VectorDistanceMetric.COSINE, "tenant_id"
            ),
        )
        self.assertEqual(
            parsed(index)["entries"][0]["query"]["root"],
            {
                "create_index": {
                    "spec": {
                        "node_vector": {
                            "label": "Doc",
                            "property": "embedding",
                            "dimension": 3,
                            "metric": "cosine",
                            "tenant_property": "tenant_id",
                        }
                    },
                    "if_not_exists": True,
                }
            },
        )

        with self.assertRaises(ValueError):
            IndexSpec.node_vector("Doc", "embedding", 0, VectorDistanceMetric.COSINE)

    def test_repeat_projection_and_index_metadata(self) -> None:
        traversal = (
            g()
            .n([1, 2])
            .repeat(RepeatConfig.new(sub().out()).times(2))
            .union([sub().out("FOLLOWS")])
            .coalesce([sub().out("LIKES")])
            .optional(sub().out("POSTED"))
        )
        repeat_node = parsed(traversal)["root"]["optional"]["input"]["coalesce"]["input"]["union"][
            "input"
        ]["repeat"]
        self.assertEqual(
            repeat_node,
            {
                "input": {"nodes": {"reference": {"ids": [1, 2]}}},
                "config": {
                    "traversal": {"root": {"out": {"input": "context"}}},
                    "times": 2,
                    "emit": "none",
                    "max_depth": 100,
                },
            },
        )
        self.assertEqual(
            parsed(Projection.expr("score_copy", Expr.prop("metadata.score"))),
            {"expr": {"alias": "score_copy", "expr": {"property": "metadata.score"}}},
        )
        self.assertEqual(
            parsed(IndexSpec.node_equality("User", "email")),
            {"node_equality": {"label": "User", "property": "email", "unique": False}},
        )
        self.assertEqual(
            parsed(IndexSpec.node_unique_equality("User", "email")),
            {"node_equality": {"label": "User", "property": "email", "unique": True}},
        )
        self.assertEqual(
            parsed(IndexSpec.edge_equality("PAID", "eventId")),
            {"edge_equality": {"label": "PAID", "property": "eventId"}},
        )
        self.assertEqual(
            parsed(IndexSpec.edge_unique_equality("PAID", "eventId")),
            {"edge_unique_equality": {"label": "PAID", "property": "eventId"}},
        )
        self.assertEqual(
            parsed(IndexSpec.edgeUniqueEquality("PAID", "eventId")),
            parsed(IndexSpec.edge_unique_equality("PAID", "eventId")),
        )
        self.assertEqual(
            parsed(IndexSpec.node_range("User", "age")),
            {"node_range": {"label": "User", "property": "age", "direction": "asc"}},
        )
        self.assertEqual(
            parsed(IndexSpec.node_range_with_direction("User", "age", RangeIndexDirection.ASC)),
            {"node_range": {"label": "User", "property": "age", "direction": "asc"}},
        )
        self.assertEqual(
            parsed(IndexSpec.edge_range_desc("FOLLOWS", "weight")),
            {"edge_range": {"label": "FOLLOWS", "property": "weight", "direction": "desc"}},
        )
        self.assertEqual(
            parsed(IndexSpec.node_substring("Resource", "payload")),
            {"node_substring": {"label": "Resource", "source": {"property": "payload"}}},
        )
        self.assertEqual(
            parsed(IndexSpec.edgeSubstring("CALLS", "body")),
            {"edge_substring": {"label": "CALLS", "source": {"property": "body"}}},
        )
        self.assertEqual(
            parsed(IndexSpec.node_substring_all_strings("Resource")),
            {"node_substring": {"label": "Resource", "source": "all_strings"}},
        )
        self.assertEqual(
            parsed(IndexSpec.edgeSubstringAllStrings("CALLS")),
            {"edge_substring": {"label": "CALLS", "source": "all_strings"}},
        )
        self.assertEqual(
            parsed(IndexSpec.node_text("Doc", "body")),
            {"node_text": {"label": "Doc", "property": "body"}},
        )
        self.assertEqual(
            parsed(IndexSpec.node_text("Doc", "body", None, TextAnalyzerKind.STANDARD)),
            {"node_text": {"label": "Doc", "property": "body"}},
        )
        self.assertEqual(
            parsed(IndexSpec.node_text("Doc", "body", "tenant", TextAnalyzerKind.STANDARD_STEM_EN)),
            {
                "node_text": {
                    "label": "Doc",
                    "property": "body",
                    "tenant_property": "tenant",
                    "analyzer": "standard_stem_en",
                }
            },
        )
        self.assertEqual(
            parsed(IndexSpec.edge_text("REFS", "code", None, TextAnalyzerKind.WHITESPACE_LOWERCASE)),
            {
                "edge_text": {
                    "label": "REFS",
                    "property": "code",
                    "analyzer": "whitespace_lowercase",
                }
            },
        )
        with self.assertRaises(TypeError):
            IndexSpec.node_text("Doc", "body", None, "unknown")  # type: ignore[arg-type]

    def test_query_requests(self) -> None:
        params = define_params({"tenant_id": param.string(), "limit": param.i64()})
        write_params = define_params({"data": param.array(param.object())})

        def read_query(p):
            return (
                read_batch()
                .var_as(
                    "users",
                    g()
                    .n_with_label("User")
                    .where(Predicate.eq("tenantId", p.tenant_id))
                    .limit(p.limit)
                    .value_map(["$id"]),
                )
                .returning(["users"])
            )

        def write_query(p):
            return (
                write_batch()
                .for_each_param(
                    "data", write_batch().var_as("created", g().add_n("User", {"payload": p.data}))
                )
                .returning(["created"])
            )

        request = read_query(params).to_query_request(
            params,
            {"tenant_id": "acme", "limit": 25},
            query_name="read_query",
        )
        request_json = json.loads(request.to_json_string())
        self.assertEqual(request_json["request_type"], "read")
        self.assertEqual(request_json["query_name"], "read_query")
        self.assertEqual(set(request_json["query"]), {"read"})
        self.assertEqual(request_json["query"]["read"]["returns"], ["users"])
        self.assertEqual(request_json["parameters"], {"tenant_id": "acme", "limit": 25})
        self.assertEqual(request_json["parameter_types"]["limit"], "i64")

        write_request = write_query(write_params).to_query_request(
            write_params, {"data": [{"name": "Alice"}]}
        )
        write_request_json = json.loads(write_request.to_json_string())
        self.assertEqual(write_request_json["request_type"], "write")
        self.assertEqual(set(write_request_json["query"]), {"write"})
        self.assertEqual(write_request_json["query"]["write"]["returns"], ["created"])
        self.assertEqual(QueryValue.i64(9223372036854775807), 9223372036854775807)

        self.assertIs(QueryRequest.read(read_batch()).search_consistency, SearchConsistency.STRONG)
        self.assertNotIn("search_consistency", QueryRequest.read(read_batch()).to_json_string())
        eventual = QueryRequest.read(read_batch()).with_search_consistency(
            SearchConsistency.EVENTUAL
        )
        self.assertEqual(json.loads(eventual.to_json_string())["search_consistency"], "eventual")
        self.assertNotIn(
            "search_consistency",
            QueryRequest.read(read_batch())
            .with_search_consistency(SearchConsistency.STRONG)
            .to_json_string(),
        )
        self.assertEqual(
            json.loads(
                read_query(params).to_query_json(
                    params,
                    {"tenant_id": "acme", "limit": 1},
                    search_consistency=SearchConsistency.EVENTUAL,
                )
            )["search_consistency"],
            "eventual",
        )
        with self.assertRaisesRegex(TypeError, "only valid for read requests"):
            QueryRequest.write(write_batch()).with_search_consistency(SearchConsistency.EVENTUAL)
        with self.assertRaisesRegex(TypeError, "only valid for read requests"):
            write_query(write_params).to_query_json(
                write_params, {"data": []}, search_consistency=SearchConsistency.EVENTUAL
            )
        with self.assertRaisesRegex(TypeError, "unknown search consistency"):
            QueryRequest.read(read_batch()).with_search_consistency("eventual")  # type: ignore[arg-type]

        bytes_params = define_params({"payload": param.bytes()})
        with self.assertRaises(QueryError):
            read_batch().to_query_json(bytes_params, {"payload": b"abc"})
        with self.assertRaises(TypeError):
            read_batch().var_as("bad", g().add_n("User", {"name": "Alice"}))

    def test_stream_bound_literal(self) -> None:
        bound = StreamBound.literal(10)
        self.assertEqual(bound.to_json(), {"literal": 10})
        with self.assertRaises(ValueError):
            StreamBound.literal(-1)


class HybridSearchTests(unittest.TestCase):
    """Hybrid steps always emit ``rrf_k`` (60 unless set) and nest each arm's inputs."""

    def test_source_nodes_serialize_the_wire_shape(self):
        request = read_batch().var_as(
            "hits",
            g().hybrid_search_nodes(
                "Doc",
                HybridVectorArm.of("embedding", [1, 0], 50),
                HybridTextArm.of("body", "graph", 50),
                10,
            ),
        )
        self.assertEqual(
            stringify_json(parsed(request)["entries"][0]["query"]["root"]),
            '{"hybrid_search_nodes":{"label":"Doc","vector":{"property":"embedding",'
            '"query_vector":{"value":{"f32_array":[1.0,0.0]}},"k":{"literal":50}},'
            '"text":{"property":"body","query_text":{"value":{"string":"graph"}},'
            '"k":{"literal":50}},"rrf_k":60,"limit":{"literal":10}}}',
        )

    def test_vector_search_with_sends_literal_vectors_as_f32_arrays(self):
        nodes = g().n_with_label("Doc")
        edges = g().e_with_label("LINKS_TO")
        for literal in ([1, 0], (1.5, 0.5)):
            sent = (
                '"query_vector":{"value":{"f32_array":['
                + ",".join(str(float(value)) for value in literal)
                + "]}}"
            )
            for runtime, plain in (
                (
                    g().vector_search_nodes_with("Doc", "embedding", literal, 5),
                    g().vector_search_nodes("Doc", "embedding", literal, 5),
                ),
                (
                    g().vector_search_edges_with("LINKS_TO", "embedding", literal, 5),
                    g().vector_search_edges("LINKS_TO", "embedding", literal, 5),
                ),
                (
                    nodes.vector_search_with("Doc", "embedding", literal, 5),
                    nodes.vector_search("Doc", "embedding", literal, 5),
                ),
                (
                    edges.vector_search_with("LINKS_TO", "embedding", literal, 5),
                    edges.vector_search("LINKS_TO", "embedding", literal, 5),
                ),
            ):
                with self.subTest(literal=literal, search=stringify_json(plain.into_ast())):
                    self.assertEqual(
                        stringify_json(runtime.into_ast()), stringify_json(plain.into_ast())
                    )
                    self.assertIn(sent, stringify_json(runtime.into_ast()))
        for given, sent in (
            (PropertyValue.f32_array([1, 0]), {"value": {"f32_array": [1.0, 0.0]}}),
            (PropertyInput.param("v"), {"expr": {"param": "v"}}),
            (Expr.param("v"), {"expr": {"param": "v"}}),
        ):
            with self.subTest(given=given):
                search = g().vector_search_nodes_with("Doc", "embedding", given, Expr.param("k"))
                self.assertEqual(
                    parsed(search.into_ast())["vector_search_nodes"]["query_vector"], sent
                )

    def test_vector_arm_with_sends_literal_vectors_as_f32_arrays(self):
        for literal in ([1, 0], (1.5, 0.5)):
            with self.subTest(literal=literal):
                self.assertEqual(
                    stringify_json(HybridVectorArm.with_("embedding", literal, Expr.param("k"))),
                    '{"property":"embedding","query_vector":{"value":{"f32_array":['
                    + ",".join(str(float(value)) for value in literal)
                    + ']}},"k":{"expr":{"param":"k"}}}',
                )
        self.assertEqual(
            stringify_json(HybridVectorArm.with_("embedding", PropertyValue.f32_array([1, 0]), 5)),
            '{"property":"embedding","query_vector":{"value":{"f32_array":[1.0,0.0]}},'
            '"k":{"literal":5}}',
        )

    def test_source_edges_take_runtime_inputs_and_options(self):
        edges = g().hybrid_search_edges(
            "MENTIONS",
            HybridVectorArm.with_(
                "embedding", PropertyInput.param("query_vector"), Expr.param("k")
            ),
            HybridTextArm.with_("body", PropertyInput.param("query_text"), 5),
            Expr.param("limit"),
            rrf_k=10,
            tenant_value=PropertyInput.param("tenant"),
        )
        self.assertEqual(edges.state, "edges")
        self.assertEqual(
            parsed(edges.into_ast()),
            {
                "hybrid_search_edges": {
                    "label": "MENTIONS",
                    "tenant_value": {"expr": {"param": "tenant"}},
                    "vector": {
                        "property": "embedding",
                        "query_vector": {"expr": {"param": "query_vector"}},
                        "k": {"expr": {"param": "k"}},
                    },
                    "text": {
                        "property": "body",
                        "query_text": {"expr": {"param": "query_text"}},
                        "k": {"literal": 5},
                    },
                    "rrf_k": 10,
                    "limit": {"expr": {"param": "limit"}},
                }
            },
        )
        literal_tenant = g().hybrid_search_nodes(
            "Doc",
            HybridVectorArm.of("embedding", [1], 1),
            HybridTextArm.of("body", "x", 1),
            1,
            tenant_value="acme",
        )
        self.assertEqual(
            parsed(literal_tenant.into_ast())["hybrid_search_nodes"]["tenant_value"],
            {"value": {"string": "acme"}},
        )

    def test_within_dispatches_on_the_stream_kind(self):
        vector = HybridVectorArm.of("embedding", [1, 0], 5)
        text = HybridTextArm.of("body", "graph", 5)
        nodes = parsed(
            g().n_with_label("Doc").hybrid_search("Doc", vector, text, 3, rrf_k=1).into_ast()
        )["hybrid_search_nodes_within"]
        self.assertEqual(list(nodes), ["input", "label", "vector", "text", "rrf_k", "limit"])
        self.assertIn("nodes_where", nodes["input"])
        self.assertEqual(nodes["rrf_k"], 1)
        edges = g().e(EdgeRef.all()).hybrid_search("MENTIONS", vector, text, 3)
        self.assertEqual(edges.state, "edges")
        self.assertEqual(parsed(edges.into_ast())["hybrid_search_edges_within"]["rrf_k"], 60)

    def test_within_rejects_empty_and_terminal_streams(self):
        vector = HybridVectorArm.of("embedding", [1], 1)
        text = HybridTextArm.of("body", "x", 1)
        with self.assertRaisesRegex(TypeError, "hybrid_search requires a node or edge traversal"):
            g().hybrid_search("Doc", vector, text, 1)
        with self.assertRaisesRegex(TypeError, "hybrid_search requires a node or edge traversal"):
            g().n(NodeRef.all()).count().hybrid_search("Doc", vector, text, 1)

    def test_camel_case_aliases_and_frozen_arms(self):
        vector = HybridVectorArm.of("embedding", [1], 1)
        text = HybridTextArm.of("body", "x", 1)
        traversal = g()
        self.assertEqual(
            traversal.hybridSearchNodes("Doc", vector, text, 1).into_ast(),
            traversal.hybrid_search_nodes("Doc", vector, text, 1).into_ast(),
        )
        self.assertEqual(
            traversal.hybridSearchEdges("E", vector, text, 1).into_ast(),
            traversal.hybrid_search_edges("E", vector, text, 1).into_ast(),
        )
        nodes = g().n_with_label("Doc")
        self.assertEqual(
            nodes.hybridSearch("Doc", vector, text, 1).into_ast(),
            nodes.hybrid_search("Doc", vector, text, 1).into_ast(),
        )
        self.assertEqual(
            nodes.vectorSearch("Doc", "embedding", [1], 1).into_ast(),
            nodes.vector_search("Doc", "embedding", [1], 1).into_ast(),
        )
        self.assertEqual(
            nodes.vectorSearchWith("Doc", "embedding", PropertyInput.param("v"), 1).into_ast(),
            nodes.vector_search_with("Doc", "embedding", PropertyInput.param("v"), 1).into_ast(),
        )
        with self.assertRaises(FrozenInstanceError):
            vector.k = StreamBound.literal(2)  # type: ignore[misc]
        with self.assertRaises(FrozenInstanceError):
            text.property = "title"  # type: ignore[misc]


if __name__ == "__main__":
    unittest.main()
