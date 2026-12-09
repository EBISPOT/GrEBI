#!/bin/bash
#
# The tests of updating the materialised queries without a dataload
# (dataload/nextflow/queries.nf), on the build of test_ai_anno that
# tests/run_e2e.sh leaves in out/. run_e2e.sh runs this itself for that
# subgraph; to run it again on the same build:
#
#   ./tests/run_queries_e2e.sh
#
# First the unit tests of the Python that the dataload and the update share
# (the build identity, the materialiser and its results store, the plan, the
# Postgres loader), in the image, where the loader's tests have a PostgreSQL
# to start. Then, end to end: it unpacks the release and its queries as
# someone deploying them would, starts the stack on them, and then:
#
#   1. edits a query template, adds one and removes one, and checks that the
#      plan (the dry run) says exactly that and changes nothing;
#   2. runs the update against the stack while it serves: the two queries are
#      run, by two tasks at once on a copy of the Neo4j store each, and
#      loaded, the removed one is dropped, the other tables are not touched,
#      and the API, never restarted, serves the result;
#   3. runs it again: there is nothing to do;
#   4. restarts the stack: it keeps what the update loaded, and its database
#      cannot be started a second time by an update while it runs;
#   5. starts a fresh stack on the release and the updated queries.tar.xz: it
#      loads what the updated one serves;
#   6. puts the templates back as they were and runs the update on the first
#      stack, stopped: on its own database and Neo4j store;
#   7. starts that whole stack in test mode: it serves what the dataload
#      built, as the snapshots in tests/expected_output have it.
#
# An update changes out/ (queries.tar.xz, the query tables and download
# tables, the results store), and step 6 puts it back. If the test stops
# before that, run tests/run_e2e.sh again (it resumes, and publishes the
# build's own files again) before the next attempt.
#
set -Eeuo pipefail

SUBGRAPH=test_ai_anno
# What the test does to the templates. CHANGED and its copy ADDED are
# parameterised, so the API can be asked for their rows; REMOVED is standalone.
CHANGED=studies_by_exposure
ADDED=studies_by_exposure_again
REMOVED=exposure_study_counts
TEMPLATES_SUBDIR=exposures
EXAMPLE="exposure_id=ecto:9000281"

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
GREBI_HOME="$(dirname "$SCRIPT_DIR")"
IMAGE=ghcr.io/ebispot/grebi_combined:dev
OUT="$GREBI_HOME/out"
WORK="$GREBI_HOME/tmp/queries_e2e"
STACK="$WORK/release"
STACK_CONTAINER=grebi-queries-e2e

export GREBI_SUBGRAPHS="$SUBGRAPH"
export GREBI_NF_CONFIG="${GREBI_NF_CONFIG:-dataload/nextflow/local_4g_nextflow.config}"

step() { echo; echo "=== $* ==="; }
fail() { echo "FAILED: $*" >&2; exit 1; }

stop_stack() {
    docker stop -t 60 "$STACK_CONTAINER" > /dev/null 2>&1 || true
    docker rm -f "$STACK_CONTAINER" > /dev/null 2>&1 || true
}
trap stop_stack EXIT

start_stack() {
    stop_stack
    docker run -d --name "$STACK_CONTAINER" -u "$(id -u):$(id -g)" -v "$STACK:/data" -w /data \
        -e GREBI_SERVICES=postgres,api -e GREBI_QUERY_TEMPLATES_PATH=/data/queries/query_templates -e PUBLIC_URL=/ \
        "$IMAGE" /opt/entrypoint.sh run > /dev/null
    wait_for_api
    STACK_IP=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$STACK_CONTAINER")
}

wait_for_api() {
    for _ in $(seq 1 150); do
        if docker exec "$STACK_CONTAINER" curl -sf localhost:8090/api/v1/graphs > /dev/null 2>&1; then return 0; fi
        sleep 2
    done
    docker logs "$STACK_CONTAINER" 2>&1 | tail -30
    tail -30 "$STACK/logs/queries.log" "$STACK/logs/api.log" 2> /dev/null || true
    fail "the stack's API did not come up"
}

sql() { docker exec "$STACK_CONTAINER" psql -h localhost -U grebi -d grebi -At -c "$1"; }
api() { docker exec "$STACK_CONTAINER" curl -sf "localhost:8090/api/v1/graphs/$SUBGRAPH/$1"; }
hash_of() { sql "select query_hash from graph_queries where graph = '$SUBGRAPH' and query_id = '$1'"; }
# every query but those named, with its hash and when it was loaded
others() { sql "select query_id, query_hash, loaded_at from graph_queries where graph = '$SUBGRAPH' and query_id not in ('$CHANGED', '$ADDED', '$REMOVED') order by 1"; }
planned() { python3 -c 'import json, sys; p = json.load(open(sys.argv[1])); print(json.dumps(p["graphs"][sys.argv[2]][sys.argv[3]]))' "$OUT/queries_plan.json" "$SUBGRAPH" "$1"; }
# the values of a column over the rows the API returns for a template's example
column_of() { api "query/$1?$EXAMPLE&size=100" | python3 -c 'import json, sys; print(json.dumps(sorted({str(r[sys.argv[1]]) for r in json.load(sys.stdin)["content"]})))' "$2"; }
rows_of() { api "query/$1?$EXAMPLE&size=1" | python3 -c 'import json, sys; print(json.load(sys.stdin)["totalElements"])'; }
templates_served() { api "query_templates" | python3 -c 'import json, sys; print(" ".join(sorted(t["id"] for t in json.load(sys.stdin))))'; }
expect() { [ "$2" = "$3" ] || fail "$1: expected '$3', got '$2'"; }

update() { bash "$GREBI_HOME/dataload/scripts/update_queries_local.sh" "$@" 2>&1 | grep -v "no process matching config selector"; }
update_live() {
    PGHOST=$STACK_IP PGPORT=5432 PGUSER=grebi PGDATABASE=grebi GREBI_QUERY_YAMLS_PATH="$WORK/templates" \
        update --templates_dest "$STACK/queries/query_templates" --api_url "http://$STACK_IP:8090" "$@"
}

cd "$GREBI_HOME"
for f in release.tar.xz queries.tar.xz "${SUBGRAPH}_neo4j.tar.xz" BUILD; do
    [ -f "$OUT/$f" ] || fail "$OUT/$f is not there: run tests/run_e2e.sh $SUBGRAPH first"
done

step "The unit tests of the dataload's Python"
docker run --rm -e PYTHONDONTWRITEBYTECODE=1 -v "$GREBI_HOME:$GREBI_HOME:ro" -w "$GREBI_HOME" --entrypoint bash "$IMAGE" -c '
    set -e
    (cd dataload/scripts && python3 -m unittest test_build_id)
    (cd dataload/07_run_queries && python3 -m unittest test_grebi_materialise test_grebi_queries test_update_queries)
    (cd dataload/nextflow/processes/08_create_postgres && python3 -m unittest test_load_postgres)' \
    || fail "the unit tests of the dataload's Python"

step "Unpacking the release and its queries"
stop_stack
rm -rf "$WORK" "$OUT/neo_stores" "$GREBI_HOME/tmp/update_queries"
mkdir -p "$WORK"
tar -xJf "$OUT/release.tar.xz" -C "$WORK"
tar -xJf "$OUT/queries.tar.xz" -C "$WORK"
QUERIES_IN_RELEASE=$(ls "$STACK"/queries/tables/matq_*.json | wc -l)

step "Starting the stack: it loads the query tables"
start_stack
expect "queries loaded by the stack" "$(sql "select count(*) from graph_queries")" "$QUERIES_IN_RELEASE"
HASH_AT_FIRST=$(hash_of "$CHANGED")
ALL_AT_FIRST=$(sql "select query_id, query_hash from graph_queries order by 1")
[ -n "$HASH_AT_FIRST" ] || fail "$CHANGED is not among the queries of the release"
[ -n "$(hash_of "$REMOVED")" ] || fail "$REMOVED is not among the queries of the release"
expect "resources before the edit" "$(column_of "$CHANGED" resource)" '["GWAS Catalog"]'

step "Editing a template, adding one, removing one"
cp -r "$GREBI_HOME/query_templates" "$WORK/templates"
T="$WORK/templates/$TEMPLATES_SUBDIR"
sed -i "s/THEN 'GWAS Catalog'/THEN 'GWAS Catalog (edited)'/" "$T/$CHANGED.yaml"
grep -q "GWAS Catalog (edited)" "$T/$CHANGED.yaml" || fail "the edit of $CHANGED.yaml did not apply"
sed "s/^title: .*/title: Studies of an environmental exposure, again/" "$GREBI_HOME/query_templates/$TEMPLATES_SUBDIR/$CHANGED.yaml" > "$T/$ADDED.yaml"
rm "$T/$REMOVED.yaml"

step "1. The plan (a dry run)"
OTHERS_BEFORE=$(others)
update_live --dry_run true
expect "planned new" "$(planned new)" "[\"$ADDED\"]"
expect "planned changed" "$(planned changed)" "[\"$CHANGED\"]"
expect "planned removed" "$(planned removed)" "[\"$REMOVED\"]"
expect "the dry run changed nothing" "$(sql "select query_id, query_hash from graph_queries order by 1")" "$ALL_AT_FIRST"

step "2. The update, against the stack while it serves"
# Each of the two queries has a task of its own ("all"), and the two run at
# once, each with a Neo4j of its own on its own copy of the store, in the
# directory given for the copies (a RAM disk, where there is one to give).
COPIES="$WORK/neo4j_copies"
touch "$WORK/before_the_update"
update_live --query_tasks all --neo4j_work_dir "$COPIES"
# each task leaves the queries it was given in its task directory
SHARES=$(find "$(readlink -f "$GREBI_HOME/tmp")/NXF_WORK" -name queries_run.txt -newer "$WORK/before_the_update" -exec cat {} + | sort | tr '\n' ' ')
expect "the queries each task was given" "$SHARES" "$CHANGED $ADDED "
expect "the copies of the store left when the tasks ended" "$(ls -A "$COPIES")" ""
grep -q " 0 wrong" "$OUT/queries_check.txt" || fail "the update's own check: $(cat "$OUT/queries_check.txt")"
HASH_EDITED=$(hash_of "$CHANGED")
[ "$HASH_EDITED" != "$HASH_AT_FIRST" ] || fail "$CHANGED was not loaded again"
[ -n "$(hash_of "$ADDED")" ] || fail "$ADDED was not loaded"
expect "$REMOVED is gone" "$(hash_of "$REMOVED")" ""
expect "$REMOVED has no table" "$(sql "select count(*) from pg_class where relname = 'matq_${SUBGRAPH}_${REMOVED}'")" "0"
expect "the other tables were not touched" "$(others)" "$OTHERS_BEFORE"
# the API was not restarted: it has read the new rows and the new templates
expect "resources after the edit" "$(column_of "$CHANGED" resource)" '["GWAS Catalog (edited)"]'
expect "resources of the added template" "$(column_of "$ADDED" resource)" '["GWAS Catalog"]'
case " $(templates_served) " in *" $ADDED "*) ;; *) fail "the API does not offer $ADDED: $(templates_served)" ;; esac
grep -q "\"$REMOVED\"" <<< "$(api "materialised_queries")" && fail "the API still lists $REMOVED"
# what is published is what is loaded
PACKED=$(tar -tJf "$OUT/queries.tar.xz")
grep -q "tables/matq_${SUBGRAPH}_${ADDED}.pgbin" <<< "$PACKED" || fail "queries.tar.xz has no table of $ADDED"
grep -q "tables/matq_${SUBGRAPH}_${REMOVED}\." <<< "$PACKED" && fail "queries.tar.xz still has the table of $REMOVED"
grep -q "query_templates/$TEMPLATES_SUBDIR/$ADDED.yaml" <<< "$PACKED" || fail "queries.tar.xz has no template of $ADDED"
[ -f "$OUT/query_results/$SUBGRAPH/$ADDED.csv.gz" ] || fail "no download table of $ADDED"
[ ! -e "$OUT/query_results/$SUBGRAPH/$REMOVED.csv.gz" ] || fail "the download table of $REMOVED is still published"

step "3. The update again: nothing to do"
PACKED_AT=$(stat -c %Y "$OUT/queries.tar.xz")
update_live
expect "nothing to do" "$(python3 -c 'import json, sys; print(json.load(open(sys.argv[1]))["nothing_to_do"])' "$OUT/queries_plan.json")" "True"
expect "queries.tar.xz was not packed again" "$(stat -c %Y "$OUT/queries.tar.xz")" "$PACKED_AT"

step "4. The stack restarted: it keeps what the update loaded"
docker restart "$STACK_CONTAINER" > /dev/null
wait_for_api
expect "$CHANGED after a restart" "$(hash_of "$CHANGED")" "$HASH_EDITED"
[ "$(rows_of "$ADDED")" -gt 0 ] || fail "$ADDED returns no rows after a restart"
# its PostgreSQL holds its data directory: an update that would start another on it is refused
if GREBI_STACK="$STACK" update --dry_run true > "$WORK/refused.log" 2>&1; then
    fail "an update started PostgreSQL on the data directory of a running stack"
fi
grep -q "is in use" "$WORK/refused.log" || fail "the update was not refused for the stack being up: $(tail -5 "$WORK/refused.log")"
UPDATED=$(sql "select query_id, query_hash from graph_queries order by 1")
stop_stack
# A PostgreSQL killed in a container (a restart that does not wait for it)
# leaves the lock file of its socket in the container, naming its process id,
# and after the restart that id can be another process's: here it is made to
# be. The stack's PostgreSQL starts all the same.
docker run --rm -u "$(id -u):$(id -g)" -v "$STACK:/data" -w /data --entrypoint bash "$IMAGE" -c '
    getent passwd "$(id -u)" > /dev/null || echo "grebi:x:$(id -u):$(id -g)::/tmp:/bin/bash" >> /etc/passwd
    sleep 600 &
    echo $! > /var/run/postgresql/.s.PGSQL.5432.lock
    echo $! > postgres_data/postmaster.pid
    bash /opt/start_postgres.sh > /tmp/postgres.log 2>&1 &
    for _ in $(seq 1 60); do
        if pg_isready -q -h localhost; then pg_ctl -D postgres_data stop -m fast > /dev/null; exit 0; fi
        sleep 1
    done
    cat /tmp/postgres.log
    exit 1' || fail "PostgreSQL did not start over the lock files a killed one left"

step "5. A fresh stack on the updated queries.tar.xz"
mkdir -p "$WORK/fresh"
tar -xJf "$OUT/release.tar.xz" -C "$WORK/fresh"
tar -xJf "$OUT/queries.tar.xz" -C "$WORK/fresh"
FIRST_STACK=$STACK
STACK="$WORK/fresh/release"
start_stack
expect "the queries a fresh stack loads" "$(sql "select query_id, query_hash from graph_queries order by 1")" "$UPDATED"
expect "resources after the edit, on a fresh stack" "$(column_of "$CHANGED" resource)" '["GWAS Catalog (edited)"]'
[ "$(rows_of "$ADDED")" -gt 0 ] || fail "$ADDED returns no rows on a fresh stack"
stop_stack
STACK=$FIRST_STACK
rm -rf "$WORK/fresh"

step "6. The templates put back, updated on the stopped stack"
GREBI_STACK="$STACK" update
grep -q " 0 wrong" "$OUT/queries_check.txt" || fail "the update's own check: $(cat "$OUT/queries_check.txt")"
expect "planned new" "$(planned new)" "[\"$REMOVED\"]"
expect "planned changed" "$(planned changed)" "[\"$CHANGED\"]"
expect "planned removed" "$(planned removed)" "[\"$ADDED\"]"
diff -r "$GREBI_HOME/query_templates" "$STACK/queries/query_templates" > /dev/null || fail "the stack's templates are not the repository's"

step "7. The whole stack in test mode: it serves what the dataload built"
docker run --rm -u "$(id -u):$(id -g)" -v "$GREBI_HOME:$GREBI_HOME" -w "$STACK" \
    -e GREBI_SUBGRAPHS="$SUBGRAPH" -e PUBLIC_URL=/ \
    -e GREBI_SERVICES=postgres,api,neo4j,cypher_service \
    -e GREBI_POSTGRES_DATA="$STACK/postgres_data" -e GREBI_SQLITE_SEARCH_PATH="$STACK" \
    -e GREBI_QUERY_TEMPLATES_PATH="$STACK/queries/query_templates" \
    -e NEO4J_server_directories_data="$STACK/${SUBGRAPH}_neo4j/data" -e NEO4J_server_directories_logs="$STACK" \
    -e GREBI_NEO_HEAP=512m -e GREBI_PG_SHARED_BUFFERS=128MB -e GREBI_PG_WORK_MEM=64MB \
    -e GREBI_EXPORT_SNAPSHOTS=true -e GREBI_EXPECTED_DIR="$GREBI_HOME/tests/expected_output" \
    "$IMAGE" /opt/entrypoint.sh test || fail "the stack's tests after the update"

# the queries are those of the release again, each with the hash it had
start_stack
expect "the queries after the round trip" "$(sql "select query_id, query_hash from graph_queries order by 1")" "$ALL_AT_FIRST"
stop_stack

echo
echo "The update of the queries passed end to end."
