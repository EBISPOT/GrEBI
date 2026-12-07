#!/bin/bash
#
# Starts the stack's PostgreSQL on the data directory of a release. Run by
# supervisord (combined_supervisord.conf).
#
set -e

if [ -n "${GREBI_POSTGRES_DATA:-}" ]; then
    PGDATA=$GREBI_POSTGRES_DATA
else
    PGDATA=$(ls -d postgres_data* 2>/dev/null | head -1)
fi
if [ -n "${GREBI_PG_USER:-}" ]; then
    chown -R "$GREBI_PG_USER" "$PGDATA"
fi
PGDATA=$(readlink -f "$PGDATA")

# The data directory is held with a lock beside it for as long as PostgreSQL
# runs: an update of the queries (queries.nf) that starts a PostgreSQL of its
# own on a stopped stack's directory takes the same lock
# (dataload/nextflow/lib/local_postgres.sh), so neither starts on the other.
# The server started below keeps the descriptor, and with it the lock.
exec 9> "$(dirname "$PGDATA")/.$(basename "$PGDATA").lock"
if ! flock -n 9; then
    echo "$PGDATA is in use: an update of its queries is running on it" >&2
    exit 1
fi

# What a server that ran here before has left names its process by an id,
# and ids mean nothing from one container to another, or in this one after a
# restart: the id may by now be the API's, and PostgreSQL would take that for
# a server still running and refuse to start. The lock above is what says
# that none is. So the pid file goes, and the lock file of the socket, which
# is in the container's own filesystem and outlives a restart of it.
rm -f "$PGDATA/postmaster.pid"
for dir in /var/run/postgresql /tmp; do
    rm -f "$dir/.s.PGSQL.5432" "$dir/.s.PGSQL.5432.lock" 2>/dev/null || true
done

exec postgres -D "$PGDATA" -p 5432 -c listen_addresses='*' \
    -c shared_buffers="${GREBI_PG_SHARED_BUFFERS:-128MB}" \
    -c work_mem="${GREBI_PG_WORK_MEM:-64MB}" \
    -c maintenance_work_mem="${GREBI_PG_MAINTENANCE_WORK_MEM:-256MB}" \
    -c max_wal_size="${GREBI_PG_MAX_WAL_SIZE:-1GB}"
