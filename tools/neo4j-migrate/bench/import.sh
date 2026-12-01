#!/usr/bin/env bash
# Bulk-load a neo4j-datagen dataset into the 'neo4j' container's default database,
# then create constraints/indexes and enable CDC (txLogEnrichment FULL).
#
# usage: import.sh <dataset> [dims=1536] [threads=$(nproc)]
#   <dataset> is a directory name under $IMPORT_ROOT (mounted at /import in the container).
set -euo pipefail

DATASET=${1:?usage: import.sh <dataset> [dims] [threads]}
DIMS=${2:-1536}
THREADS=${3:-$(nproc)}
IMAGE=${IMAGE:-neo4j:5.26-enterprise}
CONTAINER=${CONTAINER:-neo4j}
NEO4J_ROOT=${NEO4J_ROOT:-/work/neo4j}
IMPORT_ROOT=$NEO4J_ROOT/import
PASSWORD=${NEO4J_PASSWORD:-migration-bench}

[[ -f $IMPORT_ROOT/$DATASET/import.args ]] || { echo "no $IMPORT_ROOT/$DATASET/import.args" >&2; exit 1; }
cypher() { docker exec -i "$CONTAINER" cypher-shell -u neo4j -p "$PASSWORD" --format plain "$@"; }
now() { date +%s.%N; }
elapsed() { awk -v a="$1" -v b="$(now)" 'BEGIN { printf "%.1f", b - a }'; }

T_ALL=$(now)
echo "== stopping $CONTAINER"
docker stop -t 300 "$CONTAINER" >/dev/null

echo "== neo4j-admin import ($DATASET, threads=$THREADS)"
mapfile -t SOURCES < <(sed "s#@DIR@#/import/$DATASET#g" "$IMPORT_ROOT/$DATASET/import.args")
T=$(now)
docker run --rm --user 7474:7474 \
  -v "$NEO4J_ROOT/data:/data" -v "$NEO4J_ROOT/logs:/logs" -v "$IMPORT_ROOT:/import" \
  -e NEO4J_ACCEPT_LICENSE_AGREEMENT=eval -e HEAP_SIZE=16g \
  "$IMAGE" neo4j-admin database import full neo4j \
  --overwrite-destination --threads="$THREADS" --high-parallel-io=on \
  --array-delimiter=';' --id-type=string --verbose=false \
  --report-file="/logs/import-$DATASET.report" \
  "${SOURCES[@]}"
IMPORT_SECS=$(elapsed "$T")

echo "== starting $CONTAINER"
T=$(now)
docker start "$CONTAINER" >/dev/null
for _ in $(seq 1 600); do
  [[ $(cypher -d system "SHOW DATABASE neo4j YIELD currentStatus RETURN currentStatus" 2>/dev/null | tail -1) == '"online"' ]] && break
  sleep 1
done
cypher "RETURN 1" >/dev/null
START_SECS=$(elapsed "$T")

echo "== constraints + indexes"
T=$(now)
cypher <<EOF
CREATE CONSTRAINT person_pid IF NOT EXISTS FOR (n:Person) REQUIRE n.pid IS UNIQUE;
CREATE CONSTRAINT company_cid IF NOT EXISTS FOR (n:Company) REQUIRE n.cid IS UNIQUE;
CREATE CONSTRAINT topic_tid IF NOT EXISTS FOR (n:Topic) REQUIRE n.tid IS UNIQUE;
CREATE CONSTRAINT document_did IF NOT EXISTS FOR (n:Document) REQUIRE n.did IS UNIQUE;
CREATE RANGE INDEX person_email IF NOT EXISTS FOR (n:Person) ON (n.email);
CREATE VECTOR INDEX document_embedding IF NOT EXISTS FOR (n:Document) ON (n.embedding)
  OPTIONS {indexConfig: {\`vector.dimensions\`: $DIMS, \`vector.similarity_function\`: 'cosine'}};
CALL db.awaitIndexes(86400);
EOF
INDEX_SECS=$(elapsed "$T")

echo "== enabling CDC (txLogEnrichment FULL)"
cypher -d system 'ALTER DATABASE neo4j SET OPTION txLogEnrichment "FULL" WAIT;'
cypher -d system "SHOW DATABASE neo4j YIELD name, currentStatus, options"

echo "== summary"
cypher "SHOW INDEXES YIELD name, type, state, populationPercent RETURN name, type, state, populationPercent ORDER BY name"
docker exec "$CONTAINER" du -sh /data/databases/neo4j /data/transactions/neo4j
echo "import=${IMPORT_SECS}s start=${START_SECS}s indexes=${INDEX_SECS}s total=$(elapsed "$T_ALL")s"
