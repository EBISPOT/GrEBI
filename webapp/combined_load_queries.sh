#!/bin/bash
#
# Loads the query tables of a release's queries.tar.xz (unpacked beside the
# release, as queries/) into the stack's own PostgreSQL, whose data directory
# holds the base of the build only. Run by supervisord when the stack starts.
#
# The first start loads every table. Later starts find that the directory is
# the one they loaded and do nothing, so that an update of the queries made to
# the database since (dataload/nextflow/queries.nf) stays. A queries/
# directory replaced by a newer one (a later queries.tar.xz unpacked in its
# place) has its new and changed tables loaded and the tables of removed
# queries dropped. The API starts once this has finished (see the api program
# in combined_supervisord.conf), so it comes up with every table, and polls
# for later changes.
#
set -u

STACK_DIR="${GREBI_STACK_DIR:-$PWD}"
TABLES_DIR="${GREBI_QUERIES_DIR:-$STACK_DIR/queries/tables}"
DONE="$STACK_DIR/logs/queries_loaded"
FAILED="$STACK_DIR/logs/queries_failed"
rm -f "$DONE" "$FAILED"

if ! ls "$TABLES_DIR"/matq_*.json >/dev/null 2>&1; then
    echo "No query tables in $TABLES_DIR: nothing to load"
    touch "$DONE"
    exit 0
fi

export PGHOST=localhost PGPORT=5432 PGUSER=grebi PGDATABASE=grebi
echo "Waiting for PostgreSQL..."
for i in $(seq 1 1800); do
    if pg_isready -q; then break; fi
    sleep 1
done

if python3 -u /opt/grebi_dataload/nextflow/processes/08_create_postgres/load_postgres.py queries \
        --dir "$TABLES_DIR" --prune --if-changed --wait-for-lock; then
    touch "$DONE"
else
    echo "Loading the query tables failed; the API starts with the tables that are loaded"
    touch "$FAILED"
    exit 1
fi
