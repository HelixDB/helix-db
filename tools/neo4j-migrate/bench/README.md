# Neo4j migration bench data

Source-side harness for benchmarking `helix-neo4j-migrate`: bulk-load a synthetic
knowledge graph with embeddings into Neo4j 5.26 Enterprise, enable CDC, then run a
live write workload while the migration runs. Run on the EC2 bench box, not locally.

| Path | What |
|---|---|
| `datagen/` | `neo4j-datagen`: deterministic, parallel `neo4j-admin import` CSV generator (standalone crate) |
| `import.sh` | stop container, `neo4j-admin database import full`, restart, constraints + indexes, CDC on |
| `live_writer.py` | rate-limited mixed write workload (creates, SET/REMOVE, labels, rel updates, deletes, multi-statement txs) |

Schema (counts for `--scale N`): `Person` N (20% also `:Employee`), `Company` N/20,
`Topic` max(N/50,10), `Document` N with a `--dims` float[] embedding. Rels: `WORKS_AT` N,
`KNOWS` 5N, `AUTHORED` N, `MENTIONS` 3N, `CITES` 2N. Keys are `p<i>`, `c<i>`, `t<i>`, `d<i>`.
Optional props vary (10% no `age`, 30% no `nicknames`, 15% no `tags`, 5% no `score`, 10% no `revenue`).

```bash
# build (box)
source ~/.cargo/env && cd /work/bench/datagen && cargo build --release
# generate into the container's import mount (output dir must be empty)
sudo install -d -o ubuntu /work/neo4j/import/small
datagen/target/release/neo4j-datagen --out /work/neo4j/import/small --scale 20000 --dims 1536 --seed 42
# load + constraints + vector index + CDC (args: dataset dir under /work/neo4j/import, dims, threads)
./import.sh small 1536
# live workload (venv: python3 -m venv /work/venv && /work/venv/bin/pip install neo4j)
/work/venv/bin/python live_writer.py --scale 20000 --tps 50 --duration 30 --json /work/bench/live.json
```

`live_writer.py` runs until `--duration` or SIGTERM/SIGINT and prints achieved tps, per-op
counts, no-op picks (entity already deleted) and the summed Neo4j update counters.
New entities use `live-<run-id>-p<n>` / `live-<run-id>-d<n>` keys. Driver-written embeddings
are stored as `double[]`; imported ones as `float[]` (both are `LIST<FLOAT>` in Cypher).

CDC check: `CALL db.cdc.current()` -> write -> `CALL db.cdc.query(<id>, [])`.
