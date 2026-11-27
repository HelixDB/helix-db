#!/usr/bin/env python3
"""Check AggregateFold and calendar buckets against a running image.

`seed` loads a few thousand orders (typed datetimes, `YYYY-MM-DD` text and
awkward dates, with missing and non-numeric totals), checks every fold against
an oracle computed from the same data, and saves the answers; `verify` checks,
after a restart, that the same queries answer the same.
"""
import calendar
import json
import random
import re
import sys
import threading
import urllib.error
import urllib.request
from datetime import datetime, timezone

ORDERS = 3000
CUSTOMERS = 40
STATUSES = ["paid", "refunded", "pending", "void"]
FNS = ["count", "sum", "mean", "var_samp", "min", "max"]
ANSWERS = "/tmp/aggregate_fold_answers.json"

AWKWARD_DATES = [
    "2024-02-29", "2023-02-29", "2024-12-31", "2025-01-01", "1969-12-31", "2019-01-01",
    "2100-01-01", "2024", "2024-02", "2024-02-29T10:00:00Z", "not a date", "", " 2024-03-01",
    "2024-3-1", 20240229, None, "absent",
]


def post(port, path, body):
    request = urllib.request.Request(
        f"http://127.0.0.1:{port}{path}",
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=120) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as error:
        return error.code, json.loads(error.read())


def run(port, kind, queries, returns=None):
    entries = [{"query": {"name": name, "root": root}} for name, root in queries.items()]
    body = {"request_type": kind, "query": {kind: {"entries": entries, "returns": returns or list(queries)}}}
    status, value = post(port, "/v2/query", body)
    assert status == 200, (status, value)
    # A fold is a terminal: its one answer arrives as the only row.
    return {name: value[name][0] if "aggregate_fold" in queries[name] else value[name] for name in value}


def label(name):
    return {"nodes_where": {"predicate": {"eq": {
        "left": {"property": "$label"}, "right": {"constant": {"string": name}}}}}}


def const(value):
    if isinstance(value, str):
        return {"constant": {"string": value}}
    return {"constant": {"i64": value}}


def prop(name):
    return {"property": name}


def fold(source, measure, functions, group=None, **extra):
    node = {"input": source, "measure": measure, "functions": functions, **extra}
    if group is not None:
        node["group"] = group
    return {"aggregate_fold": node}


def limits(max_groups=100_000, max_distinct=2_000_000, max_bytes=64 * 1024 * 1024):
    return {"max_groups": max_groups, "max_distinct": max_distinct, "max_bytes": max_bytes}


def epoch_ms(year, month=1, day=1):
    return calendar.timegm((year, month, day, 0, 0, 0)) * 1000


def parse_epoch(value):
    """The oracle for EpochMillis: typed datetimes and exact YYYY-MM-DD text only."""
    if isinstance(value, dict):
        return value["ms"]
    if isinstance(value, str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
        try:
            return int(datetime(*map(int, value.split("-")), tzinfo=timezone.utc).timestamp()) * 1000
        except ValueError:
            return None
    return None


def generate():
    rng = random.Random(20260101)
    orders = []
    for i in range(ORDERS):
        order = {"customer": i % CUSTOMERS, "qty": i % 7, "status": rng.choice(STATUSES + [None]) if i % 29 else None}
        kind = rng.random()
        if kind < 0.90:
            order["total"] = round(rng.uniform(1, 1000), 2)
        elif kind < 0.93:
            order["total"] = rng.randint(1, 500)
        elif kind < 0.95:
            order["total"] = str(rng.randint(1, 500))
        elif kind < 0.96:
            order["total"] = True
        elif kind < 0.98:
            order["total"] = None
        if i < len(AWKWARD_DATES) * 2:
            order["issued_on"] = AWKWARD_DATES[i % len(AWKWARD_DATES)]
        else:
            kind = rng.random()
            moment = epoch_ms(2019) + rng.randrange(7 * 365 * 86_400_000)
            if kind < 0.5:
                order["issued_on"] = {"ms": moment}
            elif kind < 0.85:
                day = datetime.fromtimestamp(moment // 1000, timezone.utc)
                order["issued_on"] = day.strftime("%Y-%m-%d")
            elif kind < 0.9:
                order["issued_on"] = str(2019 + rng.randrange(7))
            elif kind < 0.95:
                order["issued_on"] = None
        orders.append(order)
    return orders


def property_json(value):
    if value is None:
        return "null"
    if isinstance(value, dict):
        return {"date_time": value["ms"]}
    if isinstance(value, bool):
        return {"bool": value}
    if isinstance(value, int):
        return {"i64": value}
    if isinstance(value, float):
        return {"f64": value}
    return {"string": value}


def load(port, orders):
    for customer in range(CUSTOMERS):
        entries = {"c": {"add_n": {"label": "Customer", "properties": [["name", {"value": {"string": f"c{customer:02}"}}]]}}}
        mine = [o for o in orders if o["customer"] == customer]
        for index, order in enumerate(mine):
            properties = [[key, {"value": property_json(value)}]
                          for key, value in order.items()
                          if key != "customer" and not (key == "issued_on" and value == "absent")]
            entries[f"o{index}"] = {"add_n": {"label": "Order", "properties": properties}}
            entries[f"e{index}"] = {"count": {"input": {"add_e": {
                "input": {"nodes": {"reference": {"var": "c"}}}, "label": "PLACED",
                "to": {"var": f"o{index}"}, "properties": [["w", {"value": {"i64": index}}]]}}}}
        run(port, "write", entries, returns=["c"])
    run(port, "write", {
        "i1": {"create_index": {"spec": {"node_equality": {"label": "Order", "property": "status", "unique": False}}, "if_not_exists": True}},
        "i2": {"create_index": {"spec": {"node_range": {"label": "Order", "property": "qty", "direction": "asc"}}, "if_not_exists": True}},
    })


class Oracle:
    def __init__(self, rows, measure, group):
        self.groups = {}
        self.total_rows = 0
        self.total_skipped = 0
        self.total = []
        for row in rows:
            self.total_rows += 1
            key = group(row)
            if key is None:
                self.total_skipped += 1
                continue
            value = measure(row)
            slot = self.groups.setdefault(key, {"rows": 0, "skipped": 0, "values": []})
            slot["rows"] += 1
            if value is None:
                slot["skipped"] += 1
                self.total_skipped += 1
            else:
                slot["values"].append(value)
                self.total.append(value)


def numbers(order):
    value = order.get("total")
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def functions(values):
    n = len(values)
    mean = sum(values) / n if n else None
    variance = sum((v - mean) ** 2 for v in values) / (n - 1) if n > 1 else None
    return [n, float(sum(values)), mean, variance, min(values, default=None), max(values, default=None)]


def close(left, right):
    if left is None or right is None:
        return left is right
    return abs(left - right) <= 1e-9 * max(1.0, abs(left), abs(right))


def same_values(actual, expected, where):
    assert len(actual) == len(expected), (where, actual, expected)
    for position, (a, e) in enumerate(zip(actual, expected)):
        assert close(a, e), (where, FNS[position % len(FNS)], actual, expected)


def check_fold(answer, oracle, where, grouped=True):
    if grouped:
        keyed = {g["key"]: g for g in answer["groups"]}
        assert set(keyed) == set(oracle.groups), (where, sorted(set(keyed) ^ set(oracle.groups), key=str))
        assert answer["total_groups"] == len(oracle.groups), (where, answer["total_groups"])
        for key, expected in oracle.groups.items():
            got = keyed[key]
            assert (got["count"], got["skipped"]) == (expected["rows"], expected["skipped"]), (where, key, got)
            same_values(got["values"], functions(expected["values"]), (where, key))
    assert (answer["total"]["count"], answer["total"]["skipped"]) == (oracle.total_rows, oracle.total_skipped), (where, answer["total"])
    same_values(answer["total"]["values"], functions(oracle.total), (where, "total"))


def bucket_case(thresholds, labels, guarded=True):
    """Nested Gte tests. A missing date compares false, so it reaches the lowest leaf unless guarded."""
    epoch = {"epoch_millis": prop("issued_on")}

    def build(lo, hi):
        if lo == hi:
            return const("before" if lo < 0 else labels[lo])
        mid = (lo + hi + 1) // 2
        return {"case": {"when_then": [{"when": {"compare": {
            "left": epoch, "op": "gte", "right": const(thresholds[mid])}}, "then": build(mid, hi)}],
            "else_expr": build(lo, mid - 1)}}

    tree = build(-1, len(thresholds) - 1)
    if not guarded:
        return tree
    return {"case": {"when_then": [{"when": {"compare": {
        "left": epoch, "op": "gte", "right": const(-(2 ** 62))}}, "then": tree}]}}


def calendars():
    months = [(y, m) for y in range(2019, 2026) for m in range(1, 13)]
    return {
        "month": ([epoch_ms(y, m) for y, m in months], [f"{y}-{m:02}" for y, m in months],
                  lambda ms: datetime.fromtimestamp(ms // 1000, timezone.utc).strftime("%Y-%m")),
        "quarter": ([epoch_ms(y, 3 * q + 1) for y in range(2019, 2026) for q in range(4)],
                    [f"{y}-Q{q + 1}" for y in range(2019, 2026) for q in range(4)],
                    lambda ms: (lambda d: f"{d.year}-Q{(d.month - 1) // 3 + 1}")(datetime.fromtimestamp(ms // 1000, timezone.utc))),
        "year": ([epoch_ms(y) for y in range(2019, 2026)], [str(y) for y in range(2019, 2026)],
                 lambda ms: str(datetime.fromtimestamp(ms // 1000, timezone.utc).year)),
    }


def expected_bucket(thresholds, labels, ms):
    index = max((i for i, t in enumerate(thresholds) if ms >= t), default=-1)
    return "before" if index < 0 else labels[index]


def queries(port, orders):
    """Run every fold; return {name: answer} after checking each against the oracle."""
    source = label("Order")
    answers = {}
    all_fns = lambda: ["count", "sum", "mean", "var_samp", "min", "max"]

    plain = run(port, "read", {
        "ungrouped": fold(source, {"prop": "total"}, all_fns()),
        "by_status": fold(source, {"prop": "total"}, all_fns(), {"element_prop": "status"}),
        "top_mean": fold(source, {"prop": "total"}, all_fns(), {"element_prop": "status"},
                         top={"by": 2, "desc": True, "limit": 2}),
        "bottom_max": fold(source, {"prop": "total"}, all_fns(), {"element_prop": "status"},
                           top={"by": 5, "desc": False, "limit": 1}),
        "count_only": fold(source, {"prop": "status"}, ["count"], {"element_prop": "status"}),
    })
    answers.update(plain)
    check_fold(plain["ungrouped"], Oracle(orders, numbers, lambda o: "all"), "ungrouped", grouped=False)
    assert "groups" not in plain["ungrouped"]
    status = Oracle(orders, numbers, lambda o: o["status"])
    check_fold(plain["by_status"], status, "by_status")
    ranked = sorted(status.groups, key=lambda k: (functions(status.groups[k]["values"])[2], k), reverse=True)
    assert [g["key"] for g in plain["top_mean"]["groups"]] == ranked[:2], plain["top_mean"]
    assert plain["top_mean"]["total_groups"] == len(STATUSES)
    low = min(status.groups, key=lambda k: (functions(status.groups[k]["values"])[5], k))
    assert [g["key"] for g in plain["bottom_max"]["groups"]] == [low], plain["bottom_max"]
    present = Oracle(orders, lambda o: o["status"], lambda o: o["status"])
    assert {g["key"]: g["values"] for g in plain["count_only"]["groups"]} == {
        k: [len(v["values"])] for k, v in present.groups.items()}, plain["count_only"]
    assert plain["by_status"]["total"]["skipped"] == sum(
        1 for o in orders if o["status"] is None or numbers(o) is None)

    for name, (thresholds, labels, bucket_of) in calendars().items():
        case = bucket_case(thresholds, labels)
        bucketed = run(port, "read", {
            name: fold(source, {"prop": "total"}, all_fns(), {"expr": case}),
            f"{name}_dates": fold(source, {"expr": {"epoch_millis": prop("issued_on")}}, ["count", "min", "max"], {"expr": case}),
        })
        answers.update(bucketed)

        def group_of(o):
            ms = parse_epoch(o.get("issued_on"))
            return None if ms is None else expected_bucket(thresholds, labels, ms)

        check_fold(bucketed[name], Oracle(orders, numbers, group_of), name)
        epochs = Oracle(orders, lambda o: (lambda ms: None if ms is None else float(ms))(parse_epoch(o.get("issued_on"))), group_of)
        dates = bucketed[f"{name}_dates"]
        for key, expected in epochs.groups.items():
            got = {g["key"]: g for g in dates["groups"]}[key]
            assert got["values"][0] == len(expected["values"]), (name, key, got)
            assert got["values"][1:] == [min(expected["values"]), max(expected["values"])], (name, key, got)
        loose = run(port, "read", {name: fold(source, {"prop": "total"}, ["count"], {"expr": bucket_case(thresholds, labels, guarded=False)})})[name]
        undated = sum(1 for o in orders if parse_epoch(o.get("issued_on")) is None)
        early = sum(1 for o in orders if (lambda ms: ms is not None and ms < thresholds[0])(parse_epoch(o.get("issued_on"))))
        assert {g["key"]: g["count"] for g in loose["groups"]}["before"] == undated + early, (name, loose["groups"][:2])
        # Awkward dates: leap day, a day that does not exist and text that is not a day.
        keyed = {g["key"] for g in bucketed[name]["groups"]}
        assert bucket_of(parse_epoch("2024-02-29")) in keyed and "before" in keyed, keyed
        assert sum(g["count"] for g in bucketed[name]["groups"]) == sum(
            1 for o in orders if parse_epoch(o.get("issued_on")) is not None), name

    empty = run(port, "read", {
        "empty_ungrouped": fold(label("Nothing"), {"prop": "total"}, all_fns()),
        "empty_grouped": fold(label("Nothing"), {"prop": "total"}, all_fns(), {"element_prop": "status"}),
    })
    answers.update(empty)
    assert empty["empty_ungrouped"] == {"total": {"values": [0, 0.0, None, None, None, None], "count": 0, "skipped": 0}}, empty
    assert empty["empty_grouped"] == {"groups": [], "total_groups": 0, "total": {
        "values": [0, 0.0, None, None, None, None], "count": 0, "skipped": 0}}, empty

    customers = label("Customer")
    edge_source = {"out": {"input": {"bind": {"input": customers, "name": "c"}}, "label": "PLACED"}}
    graph = run(port, "read", {
        "per_customer": fold(edge_source, {"prop": "total"}, ["count", "sum"], {"binding_prop": {"binding": "c", "prop": "name"}}),
        "orders_per_customer": fold(edge_source, {"distinct": {"at": "current"}}, ["count"], {"binding_prop": {"binding": "c", "prop": "name"}}, distinct_on=["c"]),
    })
    answers.update(graph)
    mine = Oracle(orders, numbers, lambda o: f"c{o['customer']:02}")
    got = {g["key"]: g for g in graph["per_customer"]["groups"]}
    assert len(got) == CUSTOMERS
    for key, expected in mine.groups.items():
        assert got[key]["count"] == expected["rows"], (key, got[key])
        assert got[key]["values"][0] == len(expected["values"]) and close(got[key]["values"][1], float(sum(expected["values"]))), (key, got[key])
    assert {g["key"]: g["values"] for g in graph["orders_per_customer"]["groups"]} == {
        k: [v["rows"]] for k, v in mine.groups.items()}

    limited = run(port, "read", {
        "group_limit": fold(source, {"prop": "total"}, ["count"], "element_id", limits=limits(max_groups=100)),
        "byte_limit": fold(source, {"prop": "total"}, ["count"], "element_id", limits=limits(max_bytes=4000)),
        "pair_limit": fold(edge_source, {"prop": "total"}, ["count"], {"binding_prop": {"binding": "c", "prop": "name"}},
                           distinct_on=["c"], limits=limits(max_distinct=10)),
        "group_ok": fold(source, {"prop": "total"}, ["count"], "element_id"),
    })
    answers.update(limited)
    assert limited["group_limit"] == {"too_broad": {"groups": 100}}, limited["group_limit"]
    assert list(limited["byte_limit"]) == ["too_broad"] and 0 < limited["byte_limit"]["too_broad"]["groups"] < ORDERS, limited["byte_limit"]
    assert limited["pair_limit"] == {"too_broad": {"pairs": 10}}, limited["pair_limit"]
    assert limited["group_ok"]["total_groups"] == ORDERS and len(limited["group_ok"]["groups"]) == ORDERS

    for name, bad in {
        "zero_top": fold(source, {"prop": "total"}, ["sum"], {"element_prop": "status"}, top={"by": 0, "desc": True, "limit": 0}),
        "top_past_functions": fold(source, {"prop": "total"}, ["sum"], {"element_prop": "status"}, top={"by": 1, "desc": True, "limit": 1}),
        "zero_groups": fold(source, {"prop": "total"}, ["sum"], {"element_prop": "status"}, limits=limits(max_groups=0)),
    }.items():
        status, value = post(port, "/v2/query", {"request_type": "read", "query": {"read": {
            "entries": [{"query": {"name": "r", "root": bad}}], "returns": ["r"]}}})
        assert status == 400 and value["error"] == "invalid_aggregate_fold", (name, status, value)
    status, value = post(port, "/v2/query", {"request_type": "read", "query": {"read": {
        "entries": [{"query": {"name": "r", "root": fold(source, {"prop": "total"}, [])}}], "returns": ["r"]}}})
    assert status == 400 and value["error"] == "invalid_projection_arity", value
    return answers


def concurrent(port, expected):
    source = label("Order")
    case = bucket_case(*calendars()["month"][:2])
    request = {
        "by_status": fold(source, {"prop": "total"}, FNS, {"element_prop": "status"}),
        "month": fold(source, {"prop": "total"}, FNS, {"expr": case}),
    }
    failures = []

    def worker():
        for _ in range(5):
            try:
                answer = run(port, "read", request)
                assert answer["by_status"] == expected["by_status"] and answer["month"] == expected["month"]
            except Exception as error:
                failures.append(repr(error))

    threads = [threading.Thread(target=worker) for _ in range(16)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert not failures, failures[:3]


def seed(port):
    orders = generate()
    load(port, orders)
    answers = queries(port, orders)
    concurrent(port, answers)
    with open(ANSWERS, "w") as out:
        json.dump(answers, out, sort_keys=True)


def verify(port):
    orders = generate()
    answers = queries(port, orders)
    concurrent(port, answers)
    with open(ANSWERS) as saved:
        assert json.load(saved) == json.loads(json.dumps(answers, sort_keys=True)), "answers changed across the restart"


if __name__ == "__main__":
    {"seed": seed, "verify": verify}[sys.argv[1]](int(sys.argv[2]))
    print(f"aggregate fold {sys.argv[1]} contracts passed")
