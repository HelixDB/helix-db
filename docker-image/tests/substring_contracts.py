#!/usr/bin/env python3
"""Validate substring indexes end to end through a complete image.

Every record is written twice in one transaction: under an indexed label
(`Doc` nodes, `Link` edges) and under an unindexed mirror (`Mir`, `MLink`)
with the same properties. Each query runs on both labels and, where Python
evaluates the filter the same way, against a Python oracle over the written
data. The three answers must be equal: the index may only narrow the records
it verifies, never drop one (no false negatives) or add one.

The scenario covers a property and an all-strings index on each label,
records written before the build (backfill) and after it (publisher),
updates, removed and type-changed properties, deletes with edge cascades,
the 4 MiB per-value limit, a graceful restart, a SIGKILL restart, and a drop
and recreate. `Server-Timing` must show that the index served some filters
while it exists and none once it is dropped.

Usage:
    docker-image/tests/substring_contracts.py --image IMAGE [--platform PLATFORM] [--port PORT]
"""

import argparse
import json
from pathlib import Path
import random
import re
import subprocess
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

# Load the checkout's dependency-free DSL without requiring an installed SDK.
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "sdks/python/src/helixdb"))
import dsl  # noqa: E402

G = dsl.g
P = dsl.Predicate
GP = dsl.GrepPattern
SPEC = dsl.IndexSpec

TENANTS = ["t0", "t1", "t2", "t3"]
APPS = ["a0", "a1", "a2"]
MAX_VALUE_BYTES = 4 * 1024 * 1024
WORDS = [
    "alpha", "beta", "gamma", "delta", "service", "request", "user", "cache", "disk",
    "timeout", "TimeOut", "TIMEOUT", "retry", "retry-17", "retry-404", "error 503", "errno 42",
    "Straße", "STRASSE", "ſecret", "SECRET", "Kelvin", "kelvin", "κόσμε", "ΚΌΣΜΕ",
    "日本語テキスト", "🚀launch", "naïve", "NAÏVE", "café", "x", "ab", "abc",
]
# Substrings and patterns the queries look for. Literals are also searched
# case-insensitively; regexes are written so Python's `re` agrees with the
# server's Rust regex semantics on this data.
LITERALS = ["timeout", "TIMEOUT", "retry-17", "Straße", "ſecret", "secret", "kelvin",
            "κόσμε", "日本語", "🚀", "naïve", "\"level\":\"warn\"", "error 5", "zzz-never",
            "needle-at-the-end"]
REGEXES = [r"err(or|no) \d{2,3}", r"(?i)time\s*out", r"retry-[0-9]+", r"(?i)\x{212A}elvin",
           r"\"level\":\"(warn|error)\"", r"日本語.{2}", r"^\{\"event\"", r"[α-ω]{5}"]
CYPHER_REGEXES = [r"(?i).*timeout.*", r".*retry-[0-9]+.*", r".*err(or|no) \d{2,3}.*"]


class Rejected(Exception):
    def __init__(self, status, body):
        super().__init__(f"{status}: {body}")
        self.status = status
        self.body = body


class Server:
    """One container on a named data volume that outlives restarts."""

    def __init__(self, image, platform, port, name):
        self.image = image
        self.platform = platform
        self.port = port
        self.name = name
        self.volume = f"{name}-data"
        subprocess.run(["docker", "volume", "create", self.volume], check=True, capture_output=True)

    def start(self):
        subprocess.run(["docker", "rm", "-f", self.name], capture_output=True)
        subprocess.run([
            "docker", "run", "-d", "--platform", self.platform,
            "--name", self.name, "-p", f"{self.port}:8080",
            "-e", "HELIX_DEPLOYMENT_ID=helix-internal-dev",
            "-e", "HELIX_DATA_DIR=/var/lib/helix",
            "--mount", f"type=volume,source={self.volume},target=/var/lib/helix",
            self.image,
        ], check=True, capture_output=True)
        self.wait_ready()

    def wait_ready(self, timeout=180):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                with urlopen(f"http://127.0.0.1:{self.port}/readyz", timeout=5) as response:
                    if response.status == 200:
                        return
            except (URLError, ConnectionError, OSError):
                pass
            time.sleep(0.2)
        raise AssertionError(f"{self.name} did not become ready:\n{self.logs()}")

    def restart(self):
        subprocess.run(["docker", "restart", "-t", "60", self.name], check=True, capture_output=True)
        self.wait_ready()

    def kill(self):
        subprocess.run(["docker", "kill", "--signal", "KILL", self.name], check=True, capture_output=True)
        subprocess.run(["docker", "start", self.name], check=True, capture_output=True)
        self.wait_ready()

    def logs(self):
        return subprocess.run(["docker", "logs", "--tail", "80", self.name],
                              capture_output=True, text=True).stdout

    def remove(self):
        subprocess.run(["docker", "rm", "-f", self.name], capture_output=True)
        subprocess.run(["docker", "volume", "rm", "-f", self.volume], capture_output=True)


class Client:
    def __init__(self, port):
        self.port = port
        # Filters read through the index / scanned, summed from Server-Timing.
        self.index_filters = 0
        self.scan_filters = 0

    def http(self, path, body, durable=False):
        headers = {"content-type": "application/json"}
        if durable:
            headers["x-helix-await-durable"] = "true"
        request = Request(f"http://127.0.0.1:{self.port}{path}", data=body, headers=headers)
        try:
            with urlopen(request, timeout=600) as response:
                timing = response.headers.get("server-timing") or ""
                return json.load(response), timing
        except HTTPError as error:
            text = error.read().decode()
            try:
                text = json.loads(text)
            except ValueError:
                pass
            raise Rejected(error.code, text) from error

    def count_choice(self, timing):
        found = re.search(r'sub_choice;desc="index=(\d+) scan=(\d+)', timing)
        if found:
            self.index_filters += int(found.group(1))
            self.scan_filters += int(found.group(2))
        return found

    def read(self, traversal):
        body = dsl.QueryRequest.read(
            dsl.read_batch().var_as("r", traversal).returning(["r"])).to_json_bytes()
        value, timing = self.http("/v2/query", body)
        return value["r"], timing

    def write(self, batch, retries=100):
        body = dsl.QueryRequest.write(batch).to_json_bytes()
        for _ in range(retries):
            try:
                return self.http("/v2/query", body, durable=True)[0]
            except Rejected as error:
                if (error.status == 409 and isinstance(error.body, dict)
                        and error.body.get("error") == "transaction_conflict"):
                    continue
                raise
        raise AssertionError("write kept conflicting")

    def cypher(self, query, parameters):
        value, timing = self.http(
            "/v2/cypher", json.dumps({"query": query, "parameters": parameters}).encode())
        return value["rows"], timing


def keys_of(rows):
    """Sorted `key` values of a `value_map(["key"])` result."""
    found = []
    for row in rows or []:
        value = row["key"]
        found.append(int(value["value"]) if isinstance(value, dict) else int(value))
    return sorted(found)


def make_text(rng, low, high):
    """A JSON-shaped payload of roughly `low`..`high` bytes with no newlines."""
    target = rng.randint(low, high)
    parts = []
    size = 0
    while size < target:
        part = json.dumps({
            "event": rng.choice(WORDS),
            "level": rng.choice(["info", "warn", "error", "debug"]),
            "msg": " ".join(rng.choice(WORDS) for _ in range(rng.randint(2, 12))),
        }, ensure_ascii=False, separators=(",", ":"))
        parts.append(part)
        size += len(part.encode())
    return ",".join(parts)


def make_props(rng, key):
    props = {
        "key": key,
        "tenant": rng.choice(TENANTS),
        "app": rng.choice(APPS),
        "title": " ".join(rng.choice(WORDS) for _ in range(rng.randint(1, 5))),
    }
    # p50 ~2 KB, a tail up to ~31 KB, some empty, some missing.
    shape = rng.random()
    if shape < 0.05:
        props["payload"] = ""
    elif shape < 0.10:
        pass
    elif shape < 0.15:
        props["payload"] = rng.randint(0, 1000)
    elif shape < 0.25:
        props["payload"] = make_text(rng, 8_000, 31_000)
    else:
        props["payload"] = make_text(rng, 200, 3_000)
    note = rng.random()
    if note < 0.4:
        props["note"] = " ".join(rng.choice(WORDS) for _ in range(rng.randint(1, 8)))
    elif note < 0.6:
        props["note"] = rng.randint(0, 99)
    return props


class Model:
    """The data the oracle evaluates, keyed by `key`, for nodes and edges."""

    def __init__(self):
        self.nodes = {}
        self.edges = {}
        # key -> (indexed node id, mirror node id)
        self.node_ids = {}
        self.next_key = 1


def add_nodes(client, model, rng, count):
    for start in range(0, count, 50):
        batch = dsl.write_batch()
        names = []
        new = []
        for offset in range(min(50, count - start)):
            key = model.next_key
            model.next_key += 1
            props = make_props(rng, key)
            batch = batch.var_as(f"d{offset}", G().add_n("Doc", props))
            batch = batch.var_as(f"m{offset}", G().add_n("Mir", props))
            names += [f"d{offset}", f"m{offset}"]
            new.append((offset, key, props))
        result = client.write(batch.returning(names))
        for offset, key, props in new:
            model.nodes[key] = props
            model.node_ids[key] = (result[f"d{offset}"][0]["$id"], result[f"m{offset}"][0]["$id"])


def add_edges(client, model, rng, count):
    live = sorted(model.node_ids)
    for start in range(0, count, 50):
        batch = dsl.write_batch()
        for offset in range(min(50, count - start)):
            key = model.next_key
            model.next_key += 1
            source, target = rng.choice(live), rng.choice(live)
            props = make_props(rng, key)
            props["body"] = props.pop("payload", None)
            if props["body"] is None:
                del props["body"]
            props["label2"] = rng.choice(WORDS) + " " + rng.choice(WORDS)
            batch = batch.var_as(f"d{offset}", G().n(model.node_ids[source][0]).add_e(
                "Link", model.node_ids[target][0], props))
            batch = batch.var_as(f"m{offset}", G().n(model.node_ids[source][1]).add_e(
                "MLink", model.node_ids[target][1], props))
            model.edges[key] = dict(props, source=source, target=target)
        client.write(batch.returning([]))


def mutate(client, model, rng):
    """Updates, type changes, property removals and deletes, on both labels."""
    keys = rng.sample(sorted(model.nodes), 120)
    batch = dsl.write_batch()
    for index, key in enumerate(keys):
        text = make_text(rng, 100, 4_000) + " retry-17 timeout naïve"
        for label in ("Doc", "Mir"):
            node = G().n_with_label(label).where(P.eq("key", key))
            kind = index % 4
            if kind == 0:
                batch = batch.var_as(f"{label}{index}", node.set_property("payload", text))
            elif kind == 1:
                batch = batch.var_as(f"{label}{index}", node.set_property("payload", 7))
            elif kind == 2:
                batch = batch.var_as(f"{label}{index}", node.remove_property("payload"))
            else:
                batch = batch.var_as(f"{label}{index}", node.set_property(
                    "note", "late note with TIMEOUT and κόσμε"))
        kind = index % 4
        if kind == 0:
            model.nodes[key]["payload"] = text
        elif kind == 1:
            model.nodes[key]["payload"] = 7
        elif kind == 2:
            model.nodes[key].pop("payload", None)
        else:
            model.nodes[key]["note"] = "late note with TIMEOUT and κόσμε"
    client.write(batch.returning([]))

    edge_keys = rng.sample(sorted(model.edges), 60)
    batch = dsl.write_batch()
    for index, key in enumerate(edge_keys):
        for label in ("Link", "MLink"):
            edge = G().e_with_label(label).where(P.eq("key", key))
            if index % 2 == 0:
                batch = batch.var_as(f"{label}{index}", edge.set_property(
                    "body", "edge body rewritten: error 503 retry-404"))
            else:
                batch = batch.var_as(f"{label}{index}", edge.drop())
        if index % 2 == 0:
            model.edges[key]["body"] = "edge body rewritten: error 503 retry-404"
        else:
            del model.edges[key]
    client.write(batch.returning([]))

    # Deleting a node removes its incident edges too.
    gone = rng.sample(sorted(model.nodes), 40)
    batch = dsl.write_batch()
    for index, key in enumerate(gone):
        for label in ("Doc", "Mir"):
            batch = batch.var_as(f"{label}{index}",
                                 G().n_with_label(label).where(P.eq("key", key)).drop())
        del model.nodes[key]
        del model.node_ids[key]
    client.write(batch.returning([]))
    for key in [key for key, edge in model.edges.items()
                if edge["source"] in gone or edge["target"] in gone]:
        del model.edges[key]


def check_value_limit(client, model):
    """A value of exactly 4 MiB is indexed; one byte more fails the write whole."""
    exact = "q" * (MAX_VALUE_BYTES - len("needle-at-the-end")) + "needle-at-the-end"
    key = model.next_key
    model.next_key += 1
    props = {"key": key, "tenant": "t0", "app": "a0", "title": "big", "payload": exact}
    result = client.write(dsl.write_batch()
                          .var_as("d", G().add_n("Doc", props))
                          .var_as("m", G().add_n("Mir", props)).returning(["d", "m"]))
    model.nodes[key] = props
    model.node_ids[key] = (result["d"][0]["$id"], result["m"][0]["$id"])

    over = "q" * (MAX_VALUE_BYTES + 1)
    for label, props in (
        ("Doc", {"key": -1, "payload": over}),
        # The all-strings index covers every String property.
        ("Doc", {"key": -1, "title": over}),
    ):
        try:
            client.write(dsl.write_batch()
                         .var_as("m", G().add_n("Mir", {"key": -1}))
                         .var_as("d", G().add_n(label, props)).returning([]))
        except Rejected as error:
            assert error.body.get("error") == "substring_document_bytes" or \
                "substring_document_bytes" in json.dumps(error.body), error.body
        else:
            raise AssertionError(f"a {MAX_VALUE_BYTES + 1}-byte value was accepted: {list(props)}")
    rows, _ = client.read(G().n_with_label("Mir").where(P.eq("key", -1)).value_map(["key"]))
    assert not rows, "a rejected write committed part of its transaction"

    try:
        source = model.node_ids[next(iter(model.node_ids))][0]
        client.write(dsl.write_batch().var_as("e", G().n(source).add_e(
            "Link", source, {"key": -1, "body": over})).returning([]))
    except Rejected as error:
        assert "substring_document_bytes" in json.dumps(error.body), error.body
    else:
        raise AssertionError("an oversized edge value was accepted")


def string_value(record, prop):
    value = record.get(prop)
    return value if isinstance(value, str) else None


def oracle(records, prefilter, test):
    return sorted(key for key, record in records.items()
                  if all(record.get(name) == value for name, value in prefilter)
                  and test(record))


def native_cases():
    """(name, predicate builder, Python test or None, properties) per query."""
    cases = []
    for text in LITERALS:
        cases.append((f"contains {text!r}", lambda prop, t=text: P.contains(prop, t),
                      lambda value, t=text: t in value))
        cases.append((f"literal {text!r}", lambda prop, t=text: P.matches(prop, GP.literal(t)),
                      lambda value, t=text: t in value))
        cases.append((f"(?i) literal {text!r}",
                      lambda prop, t=text: P.matches(prop, GP.literal(t).case_insensitive()),
                      lambda value, t=text: re.search(re.escape(t), value, re.IGNORECASE)
                      is not None))
    for pattern in REGEXES:
        python = pattern.replace(r"\x{212A}", "K")
        cases.append((f"regex {pattern!r}", lambda prop, p=pattern: P.matches(prop, GP.regex(p)),
                      lambda value, p=python: re.search(p, value) is not None))
    return cases


PREFILTERS = [
    [],
    [("tenant", "t1")],
    [("tenant", "t2"), ("app", "a1")],
    [("tenant", "t0"), ("app", "a0")],
]


def check(client, model, phase, indexed):
    """Runs every query on the indexed and mirror labels and the oracle."""
    before_index = client.index_filters
    failures = []
    compared = 0

    def compare(name, got, mirror, expected):
        nonlocal compared
        compared += 1
        if got != mirror or (expected is not None and got != expected):
            failures.append(f"{phase}: {name}: index={got[:20]} ({len(got)}) "
                            f"mirror={mirror[:20]} ({len(mirror)}) "
                            f"oracle={None if expected is None else (expected[:20], len(expected))}")

    for family, label, mirror, records, props in (
        ("nodes", "Doc", "Mir", model.nodes, ["payload", "title", "note"]),
        ("edges", "Link", "MLink", model.edges, ["body", "label2", "title", "note"]),
    ):
        start = G().n_with_label if family == "nodes" else G().e_with_label
        for prefilter in PREFILTERS:
            equalities = [P.eq(name, value) for name, value in prefilter]
            for name, build, test in native_cases():
                # The property's own index, a property only the all-strings
                # index covers, and an OR over every String property.
                for target in (props[0], props[1], "any"):
                    if target == "any":
                        predicate = P.or_([build(prop) for prop in props])
                        check_one = lambda record, t=test: any(
                            string_value(record, prop) is not None
                            and t(string_value(record, prop)) for prop in props)
                    else:
                        predicate = build(target)
                        check_one = lambda record, t=test, p=target: (
                            string_value(record, p) is not None and t(string_value(record, p)))
                    where = P.and_(equalities + [predicate]) if equalities else predicate
                    got, timing = client.read(start(label).where(where).value_map(["key"]))
                    client.count_choice(timing)
                    other, _ = client.read(start(mirror).where(where).value_map(["key"]))
                    compare(f"{family} {name} on {target} {prefilter}", keys_of(got),
                            keys_of(other), oracle(records, prefilter, check_one))
            # The grep step and its count, after an equality prefilter.
            for pattern, python in ((GP.literal("retry-17"), r"retry\-17"),
                                    (GP.regex(r"(?i)time\s*out"), r"(?i)time\s*out"),
                                    (GP.literal("κόσμε").case_insensitive(), r"(?i)κόσμε")):
                scoped = lambda lab: start(lab).where(P.and_(equalities)) if equalities else start(lab)
                got, timing = client.read(scoped(label).grep(label, props[0], pattern)
                                          .value_map(["key"]))
                client.count_choice(timing)
                other, _ = client.read(scoped(mirror).grep(mirror, props[0], pattern)
                                       .value_map(["key"]))
                expected = oracle(records, prefilter, lambda record, p=python: (
                    string_value(record, props[0]) is not None
                    and re.search(p, string_value(record, props[0])) is not None))
                compare(f"{family} grep {python} {prefilter}", keys_of(got), keys_of(other),
                        expected)
                count, _ = client.read(scoped(label).grep(label, props[0], pattern).count())
                compare(f"{family} grep count {python} {prefilter}", [count], [len(expected)],
                        None)

        # Cypher: CONTAINS, =~ and an OR over properties, with prefilters.
        for prefilter in PREFILTERS[1:3]:
            where = " AND ".join(f"x.{name} = ${name}" for name, _ in prefilter)
            parameters = dict(prefilter)
            pattern_label = (lambda lab: f"(x:{lab})") if family == "nodes" else (
                lambda lab: f"()-[x:{lab}]->()")
            queries = []
            for text in ("timeout", "retry-17", "κόσμε", "naïve"):
                queries.append((f"x.{props[0]} CONTAINS $needle", {"needle": text},
                                lambda record, t=text: t in (string_value(record, props[0]) or "\0")))
            for pattern in CYPHER_REGEXES:
                queries.append((f"x.{props[0]} =~ $re", {"re": pattern},
                                lambda record, p=pattern: string_value(record, props[0]) is not None
                                and re.fullmatch(p, string_value(record, props[0])) is not None))
                queries.append((" OR ".join(f"x.{prop} =~ $re" for prop in props), {"re": pattern},
                                lambda record, p=pattern: any(
                                    string_value(record, prop) is not None
                                    and re.fullmatch(p, string_value(record, prop)) is not None
                                    for prop in props)))
            for condition, extra, test in queries:
                query = lambda lab: (f"MATCH {pattern_label(lab)} WHERE {where} AND ({condition}) "
                                     f"RETURN x.key AS key ORDER BY key")
                rows, timing = client.cypher(query(label), dict(parameters, **extra))
                client.count_choice(timing)
                other, _ = client.cypher(query(mirror), dict(parameters, **extra))
                compare(f"cypher {family} {condition} {extra} {prefilter}",
                        [int(row[0]) for row in rows], [int(row[0]) for row in other],
                        oracle(records, prefilter, test))

    served = client.index_filters - before_index
    print(f"{phase}: {compared} comparisons, {len(failures)} mismatches, "
          f"{served} filters served by the index", flush=True)
    if failures:
        raise AssertionError("\n".join(failures[:40]))
    if indexed:
        assert served > 0, f"{phase}: no filter read the substring index"
    else:
        assert served == 0, f"{phase}: {served} filters read a dropped substring index"


SUBSTRING_SPECS = [
    SPEC.node_substring("Doc", "payload"),
    SPEC.node_substring_all_strings("Doc"),
    SPEC.edge_substring("Link", "body"),
    SPEC.edge_substring_all_strings("Link"),
]


def wait_operation(client, operation, timeout=900):
    deadline = time.monotonic() + timeout
    while True:
        status, _ = client.read(G().get_index_operation(operation))
        if status["status"] == "succeeded":
            return status
        if status["status"] not in ("queued", "running") or time.monotonic() > deadline:
            raise AssertionError(f"index operation {operation}: {status}")
        time.sleep(0.2)


def create_indexes(client, specs):
    operations = []
    for spec in specs:
        receipt = client.write(dsl.write_batch().var_as(
            "index", G().create_index_if_not_exists(spec)).returning(["index"]))["index"]
        operations.append(receipt.get("operation_id"))
    for operation in operations:
        if operation is not None:
            status = wait_operation(client, operation)
            assert status.get("family") in (None, "substring", "secondary"), status


def drop_indexes(client, specs):
    for spec in specs:
        receipt = client.write(dsl.write_batch().var_as(
            "index", G().drop_index(spec)).returning(["index"]))["index"]
        operation = receipt.get("operation_id")
        if operation is not None:
            wait_operation(client, operation)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--image", required=True)
    parser.add_argument("--platform", default="linux/arm64")
    parser.add_argument("--port", type=int, default=18120)
    parser.add_argument("--seed", type=int, default=20261201)
    parser.add_argument("--nodes", type=int, default=3000)
    parser.add_argument("--edges", type=int, default=3000)
    args = parser.parse_args()

    rng = random.Random(args.seed)
    server = Server(args.image, args.platform, args.port, f"helixdb-substring-{random.randrange(1 << 30)}")
    try:
        server.start()
        client = Client(args.port)
        model = Model()

        # Half the data exists before the build, so the backfill indexes it.
        add_nodes(client, model, rng, args.nodes // 2)
        add_edges(client, model, rng, args.edges // 2)
        create_indexes(client, [SPEC.node_equality("Doc", "tenant"),
                                SPEC.node_equality("Doc", "app")] + SUBSTRING_SPECS)
        check(client, model, "after build", indexed=True)

        # The rest goes through the write path and the publisher.
        add_nodes(client, model, rng, args.nodes - args.nodes // 2)
        add_edges(client, model, rng, args.edges - args.edges // 2)
        mutate(client, model, rng)
        check_value_limit(client, model)
        check(client, model, "after writes", indexed=True)

        server.restart()
        check(client, model, "after restart", indexed=True)
        add_nodes(client, model, rng, 200)
        add_edges(client, model, rng, 200)
        server.kill()
        check(client, model, "after SIGKILL", indexed=True)

        drop_indexes(client, SUBSTRING_SPECS)
        mutate(client, model, rng)
        check(client, model, "after drop", indexed=False)
        create_indexes(client, SUBSTRING_SPECS)
        add_nodes(client, model, rng, 200)
        check(client, model, "after recreate", indexed=True)
        server.restart()
        check(client, model, "after recreate restart", indexed=True)
        print(f"substring contracts passed: {len(model.nodes)} nodes, {len(model.edges)} edges, "
              f"{client.index_filters} index-served and {client.scan_filters} scanned filters")
    except BaseException:
        print(server.logs(), file=sys.stderr)
        raise
    finally:
        server.remove()


if __name__ == "__main__":
    main()
