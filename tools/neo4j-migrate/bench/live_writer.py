#!/usr/bin/env python3
"""Rate-limited live write workload against a neo4j-datagen dataset.

Runs a mix of creates, property/label/relationship updates, deletes and
multi-statement transactions at --tps for --duration seconds (or until
SIGINT/SIGTERM). Existing entities are picked by key from the generator's
deterministic ranges (p<i>, c<i>, t<i>, d<i>); new entities get keys
'live-<run>-<kind><n>' so concurrent or repeated runs never collide.
Picks of already-deleted entities simply match nothing (counted as no-ops).
"""

import argparse
import json
import math
import random
import signal
import threading
import time
from collections import Counter

from neo4j import GraphDatabase

ROLES = ["engineer", "manager", "analyst", "designer", "researcher", "director"]
WORDS = "alpha beta gamma delta epsilon zeta eta theta iota kappa lambda mu".split()


class Workload:
    def __init__(self, args):
        self.a = args
        self.persons = args.scale
        self.documents = args.scale
        self.companies = max(args.scale // 20, 1)
        self.topics = max(args.scale // 50, 10)
        self.run = args.run_id or format(int(time.time()) % 0xFFFFFF, "06x")
        self.seq = 0
        self.live_dids = []
        self.lock = threading.Lock()
        self.ops = Counter()
        self.noops = Counter()
        self.errors = Counter()
        self.db_counters = Counter()

    # ---- key helpers ---------------------------------------------------
    def next_key(self, kind):
        with self.lock:
            self.seq += 1
            return f"live-{self.run}-{kind}{self.seq}"

    def pid(self, r):
        return f"p{r.randrange(self.persons)}"

    def did(self, r):
        with self.lock:
            if self.live_dids and r.random() < 0.3:
                return self.live_dids[r.randrange(len(self.live_dids))]
        return f"d{r.randrange(self.documents)}"

    def text(self, r, n):
        return " ".join(r.choice(WORDS) for _ in range(n))

    def embedding(self, r):
        v = [r.gauss(0.0, 1.0) for _ in range(self.a.dims)]
        inv = 1.0 / math.sqrt(sum(x * x for x in v))
        return [x * inv for x in v]

    # ---- operations: each returns (cypher, params) ---------------------
    def create_person(self, r):
        label = ":Person:Employee" if r.random() < 0.2 else ":Person"
        return (
            f"CREATE (p{label} {{pid: $pid, name: $name, email: $email, age: $age,"
            " joined: datetime(), active: true, nicknames: $nicks})"
            " WITH p CALL (p) { MATCH (c:Company {cid: $cid})"
            "   CREATE (p)-[:WORKS_AT {since: $since, role: $role}]->(c) }"
            " CALL (p) { UNWIND $knows AS k MATCH (q:Person {pid: k})"
            "   CREATE (p)-[:KNOWS {since: $since}]->(q) }",
            {
                "pid": (pid := self.next_key("p")),
                "name": self.text(r, 2),
                "email": f"{pid}@example.com",
                "age": r.randrange(18, 80),
                "nicks": [r.choice(WORDS) for _ in range(r.randrange(1, 4))],
                "cid": f"c{r.randrange(self.companies)}",
                "since": r.randrange(1990, 2027),
                "role": r.choice(ROLES),
                "knows": [self.pid(r) for _ in range(r.randrange(1, 6))],
            },
        )

    def create_document(self, r):
        did = self.next_key("d")
        with self.lock:
            self.live_dids.append(did)
        return (
            "CREATE (d:Document {did: $did, title: $title, body: $body, created_at: datetime(),"
            " tags: $tags, score: $score, embedding: $emb})"
            " WITH d CALL (d) { MATCH (p:Person {pid: $author})"
            "   CREATE (p)-[:AUTHORED {at: datetime()}]->(d) }"
            " CALL (d) { UNWIND $topics AS t MATCH (x:Topic {tid: t.tid})"
            "   CREATE (d)-[:MENTIONS {weight: t.w}]->(x) }",
            {
                "did": did,
                "title": self.text(r, 5),
                "body": self.text(r, 60),
                "tags": [r.choice(WORDS) for _ in range(r.randrange(1, 4))],
                "score": r.random(),
                "emb": self.embedding(r),
                "author": self.pid(r),
                "topics": [
                    {"tid": f"t{t}", "w": r.random()} for t in r.sample(range(self.topics), 3)
                ],
            },
        )

    def update_props(self, r):
        if r.random() < 0.5:
            return (
                "MATCH (p:Person {pid: $pid}) SET p.name = $name, p.age = $age, p.active = $active",
                {"pid": self.pid(r), "name": self.text(r, 2), "age": r.randrange(18, 80),
                 "active": r.random() < 0.5},
            )
        return (
            "MATCH (d:Document {did: $did}) SET d.score = $score, d.tags = $tags",
            {"did": self.did(r), "score": r.random(), "tags": [r.choice(WORDS)]},
        )

    def remove_prop(self, r):
        if r.random() < 0.5:
            return "MATCH (p:Person {pid: $pid}) REMOVE p.nicknames", {"pid": self.pid(r)}
        return "MATCH (d:Document {did: $did}) REMOVE d.score", {"did": self.did(r)}

    def add_label(self, r):
        return "MATCH (p:Person {pid: $pid}) SET p:Employee", {"pid": self.pid(r)}

    def remove_label(self, r):
        return "MATCH (p:Person {pid: $pid}) REMOVE p:Employee", {"pid": self.pid(r)}

    def delete_knows(self, r):
        return (
            "MATCH (:Person {pid: $pid})-[k:KNOWS]->() WITH k LIMIT 1 DELETE k",
            {"pid": self.pid(r)},
        )

    def update_rel(self, r):
        if r.random() < 0.5:
            return (
                "MATCH (:Person {pid: $pid})-[w:WORKS_AT]->() SET w.role = $role, w.since = $since",
                {"pid": self.pid(r), "role": r.choice(ROLES), "since": r.randrange(1990, 2027)},
            )
        return (
            "MATCH (:Document {did: $did})-[m:MENTIONS]->() WITH m LIMIT 1 SET m.weight = $w",
            {"did": self.did(r), "w": r.random()},
        )

    def delete_document(self, r):
        return "MATCH (d:Document {did: $did}) DETACH DELETE d", {"did": self.did(r)}

    SINGLE = {
        "create_person": (create_person, 15),
        "create_document": (create_document, 10),
        "update_props": (update_props, 20),
        "remove_prop": (remove_prop, 8),
        "add_label": (add_label, 6),
        "remove_label": (remove_label, 6),
        "delete_knows": (delete_knows, 8),
        "update_rel": (update_rel, 10),
        "delete_document": (delete_document, 5),
    }
    MULTI_WEIGHT = 12

    # ---- execution -----------------------------------------------------
    def pick(self, r):
        names = list(self.SINGLE) + ["multi_tx"]
        weights = [w for _, w in self.SINGLE.values()] + [self.MULTI_WEIGHT]
        return r.choices(names, weights)[0]

    def execute(self, session, r, name):
        if name == "multi_tx":
            stmts = [self.SINGLE[n][0](self, r) for n in r.choices(list(self.SINGLE), k=r.randrange(2, 6))]
        else:
            stmts = [self.SINGLE[name][0](self, r)]

        def work(tx):
            # Counters are collected per attempt; only the committed attempt is kept.
            counters = Counter()
            for q, p in stmts:
                c = tx.run(q, p).consume().counters
                counters.update({k: v for k, v in vars(c).items() if not k.startswith("_") and type(v) is int and v})
            return counters

        counters = session.execute_write(work)
        with self.lock:
            self.ops[name] += 1
            self.db_counters.update(counters)
            if not counters:
                self.noops[name] += 1


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--uri", default="bolt://localhost:7687")
    ap.add_argument("--user", default="neo4j")
    ap.add_argument("--password", default="migration-bench")
    ap.add_argument("--database", default="neo4j")
    ap.add_argument("--scale", type=int, required=True, help="the --scale the dataset was generated with")
    ap.add_argument("--dims", type=int, default=1536)
    ap.add_argument("--tps", type=float, default=50, help="target transactions per second")
    ap.add_argument("--duration", type=float, default=0, help="seconds; 0 = until SIGTERM/SIGINT")
    ap.add_argument("--workers", type=int, default=16, help="concurrent sessions")
    ap.add_argument("--seed", type=int, default=None)
    ap.add_argument("--run-id", default=None, help="key prefix for new entities (default: time-based)")
    ap.add_argument("--json", default=None, help="also write the final report to this file")
    args = ap.parse_args()

    wl = Workload(args)
    stop = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())

    driver = GraphDatabase.driver(args.uri, auth=(args.user, args.password), max_connection_pool_size=args.workers + 4)
    driver.verify_connectivity()
    interval = 1.0 / args.tps
    start = time.monotonic()
    deadline = start + args.duration if args.duration > 0 else math.inf
    slot = [start]  # next scheduled start time, shared by workers
    slot_lock = threading.Lock()

    def worker(idx):
        r = random.Random(None if args.seed is None else args.seed * 1000 + idx)
        with driver.session(database=args.database) as session:
            while not stop.is_set():
                with slot_lock:
                    due = slot[0]
                    slot[0] = due + interval
                if due >= deadline:
                    return
                if (wait := due - time.monotonic()) > 0 and stop.wait(wait):
                    return
                name = wl.pick(r)
                try:
                    wl.execute(session, r, name)
                except Exception as e:  # report and keep going; the workload must not stall
                    with wl.lock:
                        wl.errors[f"{name}: {type(e).__name__}"] += 1

    threads = [threading.Thread(target=worker, args=(i,), daemon=True) for i in range(args.workers)]
    for t in threads:
        t.start()
    last = start
    while any(t.is_alive() for t in threads):
        time.sleep(0.5)
        if (now := time.monotonic()) - last >= 10:
            last = now
            with wl.lock:
                done = sum(wl.ops.values())
            print(f"[{now - start:6.1f}s] committed={done} tps={done / (now - start):.1f}", flush=True)
    elapsed = time.monotonic() - start
    driver.close()

    done = sum(wl.ops.values())
    report = {
        "run_id": wl.run,
        "elapsed_s": round(elapsed, 2),
        "target_tps": args.tps,
        "achieved_tps": round(done / elapsed, 2),
        "committed": done,
        "ops": dict(wl.ops),
        "noop_ops": dict(wl.noops),
        "errors": dict(wl.errors),
        "db_counters": dict(wl.db_counters),
        "live_documents_created": len(wl.live_dids),
    }
    print(json.dumps(report, indent=2))
    if args.json:
        with open(args.json, "w") as f:
            json.dump(report, f, indent=2)


if __name__ == "__main__":
    main()
