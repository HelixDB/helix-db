#!/usr/bin/env python3
"""Validate hybrid (vector + BM25) search end to end through a complete image.

The scenario creates a vector and a text index on a node label (`Doc`) and an
edge label (`Link`), waits for their index operations, and writes half the
records before the builds (backfill) and half after (publisher). Every hybrid
request runs in one read batch together with the two single searches it
fuses, so all three read one snapshot. A Python reciprocal rank fusion of the
single searches is the oracle: the hybrid rows must match it in IDs, order,
`$rrf_score` (bit for bit), and `$distance` / `$score` presence and values.

It checks the source forms and the prefiltered (`Within`) forms over a
traversal, downstream `limit` (which must not reach the arms), two `rrf_k`
values, and the plan-time and run-time `k` checks. It then restarts the
container gracefully and with SIGKILL and asserts every answer again.

Usage:
    docker-image/tests/hybrid_contracts.py --image IMAGE [--platform PLATFORM] [--port PORT]
"""

import argparse
import json
from pathlib import Path
import random
import subprocess
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

# Load the checkout's dependency-free DSL without requiring an installed SDK.
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "sdks/python/src/helixdb"))
import dsl  # noqa: E402

G = dsl.g
SPEC = dsl.IndexSpec
VECTOR = dsl.HybridVectorArm
TEXT = dsl.HybridTextArm

DIMENSION = 4
WORDS = ["graph", "vector", "consensus", "raft", "index", "query", "storage", "replica",
         "shard", "latency", "cache", "planner"]
# (query vector, query text) pairs. Some texts match many records, one none.
QUERIES = [
    ([1.0, 0.0, 0.0, 0.0], "graph consensus"),
    ([0.0, 1.0, 0.5, 0.0], "raft"),
    ([0.2, 0.2, 0.9, 0.1], "storage replica shard"),
    ([0.5, 0.5, 0.5, 0.5], "zzz-never-indexed"),
]
INDEX_SPECS = [
    SPEC.node_vector("Doc", "embedding", DIMENSION, dsl.VectorDistanceMetric.EUCLIDEAN),
    SPEC.node_text("Doc", "body"),
    SPEC.edge_vector("Link", "embedding", DIMENSION, dsl.VectorDistanceMetric.EUCLIDEAN),
    SPEC.edge_text("Link", "body"),
]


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

    def http(self, request, durable=False):
        headers = {"content-type": "application/json"}
        if durable:
            headers["x-helix-await-durable"] = "true"
        http_request = Request(f"http://127.0.0.1:{self.port}/v2/query",
                               data=request.to_json_bytes(), headers=headers)
        try:
            with urlopen(http_request, timeout=600) as response:
                return json.load(response)
        except HTTPError as error:
            text = error.read().decode()
            try:
                text = json.loads(text)
            except ValueError:
                pass
            raise Rejected(error.code, text) from error

    def read(self, traversals, parameters=None):
        """Runs named traversals in one read batch, so they share one snapshot."""
        batch = dsl.read_batch()
        for name, traversal in traversals.items():
            batch = batch.var_as(name, traversal)
        request = dsl.QueryRequest.read(batch.returning(list(traversals)))
        for name, value in (parameters or {}).items():
            request = request.with_untyped_parameter(name, value)
        return self.http(request)

    def write(self, batch, retries=100):
        request = dsl.QueryRequest.write(batch)
        for _ in range(retries):
            try:
                return self.http(request, durable=True)
            except Rejected as error:
                if (error.status == 409 and isinstance(error.body, dict)
                        and error.body.get("error") == "transaction_conflict"):
                    continue
                raise
        raise AssertionError("write kept conflicting")


class Model:
    """IDs the Within streams start from; the oracle needs only what the server returns."""

    def __init__(self):
        self.docs = []
        self.reader = None
        self.readable = []


def record_props(rng, key):
    return {
        "key": key,
        "embedding": [round(rng.uniform(-1.0, 1.0), 3) for _ in range(DIMENSION)],
        "body": " ".join(rng.choice(WORDS) for _ in range(rng.randint(1, 6))),
    }


def add_docs(client, model, rng, count):
    for start in range(0, count, 50):
        batch = dsl.write_batch()
        names = []
        for offset in range(min(50, count - start)):
            batch = batch.var_as(f"d{offset}", G().add_n("Doc", record_props(rng, len(model.docs) + offset)))
            names.append(f"d{offset}")
        result = client.write(batch.returning(names))
        model.docs += [result[name][0]["$id"] for name in names]


def add_links(client, model, rng, count, first_key):
    for start in range(0, count, 50):
        batch = dsl.write_batch()
        for offset in range(min(50, count - start)):
            source, target = rng.choice(model.docs), rng.choice(model.docs)
            batch = batch.var_as(f"e{offset}", G().n(source).add_e(
                "Link", target, record_props(rng, first_key + start + offset)))
        client.write(batch.returning([]))


def add_reader(client, model, rng):
    """A `Reader` node that can read a sample of the docs, one of them twice."""
    model.readable = rng.sample(model.docs, len(model.docs) // 4)
    result = client.write(dsl.write_batch().var_as(
        "reader", G().add_n("Reader", {"name": "reader"})).returning(["reader"]))
    model.reader = result["reader"][0]["$id"]
    targets = model.readable + model.readable[:1]
    for start in range(0, len(targets), 50):
        batch = dsl.write_batch()
        for offset, target in enumerate(targets[start:start + 50]):
            batch = batch.var_as(f"r{offset}", G().n(model.reader).add_e("CAN_READ", target, {}))
        client.write(batch.returning([]))


def fuse(vector_rows, text_rows, rrf_k, limit):
    """Reciprocal rank fusion of two best-first row lists, as the server defines it."""
    fused = {}
    for annotation, rows in (("$distance", vector_rows), ("$score", text_rows)):
        for rank, row in enumerate(rows, start=1):
            hit = fused.setdefault(row["$id"], {"$id": row["$id"], "$rrf_score": 0.0})
            assert annotation not in hit, f"an arm listed {row['$id']} twice"
            hit[annotation] = row[annotation]
            # Same f64 operations, in the same arm order, as the server.
            hit["$rrf_score"] += 1.0 / (float(rrf_k) + float(rank))
    ordered = sorted(fused.values(), key=lambda hit: (-hit["$rrf_score"], hit["$id"]))
    return ordered[:limit]


def cases(model):
    """(name, input stream or None, hybrid builder, vector search, text search) per form.

    The Within forms run on a stream: the docs the reader can read (one of them
    twice), and the `Link` edges leaving them.
    """
    readable = lambda: G().n(model.reader).out("CAN_READ")
    links = lambda: G().n(model.readable).out_e("Link")
    return [
        ("source nodes", None,
         lambda vector, text, limit, rrf_k: G().hybrid_search_nodes("Doc", vector, text, limit, rrf_k=rrf_k),
         lambda query, k: G().vector_search_nodes("Doc", "embedding", query, k),
         lambda query, k: G().text_search_nodes("Doc", "body", query, k)),
        ("source edges", None,
         lambda vector, text, limit, rrf_k: G().hybrid_search_edges("Link", vector, text, limit, rrf_k=rrf_k),
         lambda query, k: G().vector_search_edges("Link", "embedding", query, k),
         lambda query, k: G().text_search_edges("Link", "body", query, k)),
        ("within nodes", readable,
         lambda vector, text, limit, rrf_k: readable().hybrid_search("Doc", vector, text, limit, rrf_k=rrf_k),
         lambda query, k: readable().vector_search("Doc", "embedding", query, k),
         lambda query, k: readable().text_search("Doc", "body", query, k)),
        ("within edges", links,
         lambda vector, text, limit, rrf_k: links().hybrid_search("Link", vector, text, limit, rrf_k=rrf_k),
         lambda query, k: links().vector_search("Link", "embedding", query, k),
         lambda query, k: links().text_search("Link", "body", query, k)),
    ]


def check(client, model, phase):
    """Every hybrid answer equals the fusion of its single searches; returns them all."""
    answers = {}
    for name, stream, hybrid, vector_search, text_search in cases(model):
        for query_vector, query_text in QUERIES:
            for k_vector, k_text, limit, rrf_k in ((10, 10, 20, 60), (25, 5, 12, 1), (3, 40, 8, 60)):
                hybrid_search = hybrid(VECTOR.of("embedding", query_vector, k_vector),
                                       TEXT.of("body", query_text, k_text), limit, rrf_k)
                traversals = {
                    "hybrid": hybrid_search,
                    # Downstream demand only cuts the fused list.
                    "first": hybrid_search.limit(1),
                    "vector": vector_search(query_vector, k_vector),
                    "text": text_search(query_text, k_text),
                }
                if stream is not None:
                    traversals["stream"] = stream()
                result = client.read(traversals)
                label = f"{phase}: {name} {query_text!r} k=({k_vector},{k_text}) limit={limit} rrf_k={rrf_k}"
                expected = fuse(result["vector"], result["text"], rrf_k, limit)
                assert result["hybrid"] == expected, \
                    f"{label}:\n hybrid={result['hybrid']}\n oracle={expected}"
                assert result["first"] == expected[:1], f"{label}: limit(1) {result['first']}"
                assert len(result["vector"]) <= k_vector and len(result["text"]) <= k_text, label
                if stream is not None:
                    # Only stream records are ranked, each once.
                    allowed = {row["$id"] for row in result["stream"]}
                    ids = [hit["$id"] for hit in result["hybrid"]]
                    assert set(ids) <= allowed and len(ids) == len(set(ids)), label
                answers[label.split(": ", 1)[1]] = result["hybrid"]
    found = sum(len(rows) for rows in answers.values())
    both = sum(1 for rows in answers.values() for hit in rows if "$distance" in hit and "$score" in hit)
    print(f"{phase}: {len(answers)} hybrid answers, {found} rows, {both} found by both arms", flush=True)
    assert both > 0, f"{phase}: no row was found by both arms; the data does not exercise fusion"
    return answers


def check_rejections(client):
    """Count rules fail with 400 whether literal or bound, for hybrid and single searches."""
    query_vector, query_text = QUERIES[0]
    rejected = [
        ({"h": G().hybrid_search_nodes("Doc", VECTOR.of("embedding", query_vector, 801),
                                       TEXT.of("body", query_text, 5), 5)},
         None, 400, "invalid_search_result_count"),
        ({"h": G().hybrid_search_nodes("Doc", VECTOR.of("embedding", query_vector, 5),
                                       TEXT.of("body", query_text, 5), 11)},
         None, 400, "invalid_search_result_count"),
        ({"h": G().hybrid_search_nodes(
            "Doc", VECTOR.with_("embedding", dsl.PropertyInput.value(
                dsl.PropertyValue.f32_array(query_vector)), dsl.Expr.param("k")),
            TEXT.of("body", query_text, 5), 5)},
         {"k": 801}, 400, "invalid_search_result_count"),
        ({"h": G().hybrid_search_nodes("Doc", VECTOR.of("embedding", query_vector, 5),
                                       TEXT.of("body", query_text, 5), dsl.Expr.param("limit"))},
         {"limit": 11}, 400, "invalid_search_result_count"),
        *(({"h": search}, {"k": k}, 400, code)
          for search in (
              G().hybrid_search_nodes(
                  "Doc", VECTOR.with_("embedding", query_vector, dsl.Expr.param("k")),
                  TEXT.of("body", query_text, 5), 5),
              G().hybrid_search_nodes(
                  "Doc", VECTOR.of("embedding", query_vector, 5),
                  TEXT.of("body", query_text, 5), dsl.Expr.param("k")),
              G().vector_search_nodes_with("Doc", "embedding", query_vector, dsl.Expr.param("k")),
              G().n_with_label("Doc").vector_search_with(
                  "Doc", "embedding", query_vector, dsl.Expr.param("k")),
              G().text_search_nodes_with("Doc", "body", query_text, dsl.Expr.param("k")),
              G().n_with_label("Doc").text_search_with(
                  "Doc", "body", query_text, dsl.Expr.param("k")))
          for k, code in ((0, "invalid_search_result_count"),
                          (-1, "invalid_search_result_count_expression"),
                          ("5", "invalid_search_result_count_expression"))),
    ]
    for traversals, parameters, status, code in rejected:
        try:
            client.read(traversals, parameters)
        except Rejected as error:
            assert (error.status == status and isinstance(error.body, dict)
                    and error.body.get("error") == code), \
                f"expected {status} {code}: {error.status} {error.body}"
        else:
            raise AssertionError(f"expected {code} for {parameters}")


def wait_operation(client, operation, timeout=900):
    deadline = time.monotonic() + timeout
    while True:
        status = client.read({"operation": G().get_index_operation(operation)})["operation"]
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
            wait_operation(client, operation)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--image", required=True)
    parser.add_argument("--platform", default="linux/arm64")
    parser.add_argument("--port", type=int, default=18130)
    parser.add_argument("--seed", type=int, default=20261218)
    parser.add_argument("--docs", type=int, default=400)
    parser.add_argument("--links", type=int, default=400)
    args = parser.parse_args()

    rng = random.Random(args.seed)
    server = Server(args.image, args.platform, args.port, f"helixdb-hybrid-{random.randrange(1 << 30)}")
    try:
        server.start()
        client = Client(args.port)
        model = Model()

        # Half the data exists before the builds, so the backfill indexes it.
        add_docs(client, model, rng, args.docs // 2)
        add_links(client, model, rng, args.links // 2, 0)
        create_indexes(client, INDEX_SPECS)
        # The rest goes through the write path and the publisher.
        add_docs(client, model, rng, args.docs - args.docs // 2)
        add_links(client, model, rng, args.links - args.links // 2, args.links // 2)
        add_reader(client, model, rng)
        before = check(client, model, "after writes")
        check_rejections(client)

        server.restart()
        assert check(client, model, "after restart") == before, "answers changed across a restart"
        server.kill()
        assert check(client, model, "after SIGKILL") == before, "answers changed across a SIGKILL"
        check_rejections(client)
        print(f"hybrid contracts passed: {len(model.docs)} docs, {args.links} links, "
              f"{len(before)} answers per phase")
    except BaseException:
        print(server.logs(), file=sys.stderr)
        raise
    finally:
        server.remove()


if __name__ == "__main__":
    main()
