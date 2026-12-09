#!/bin/bash
# Initialise and start a scratch PostgreSQL cluster with the bulk-build settings
# of dataload/nextflow/processes/08_create_postgres/create_postgres.nf.
# Runs INSIDE the pgdirect-pg container (image ghcr.io/ebispot/grebi_combined:dev).
#
#   pg_init.sh NAME [extra "key = value" lines for postgresql.conf ...]
#
# Data directory: ${PGROOT:-/scratch/work}/NAME   socket: /tmp/pgsock_NAME   port 5433
# Environment overrides: SHARED_BUFFERS (4GB), WORK_MEM (1GB), MWM (2GB),
# MAX_WAL (16GB), PAR_MAINT (12)  -- codon uses 4GB / 4GB / 64GB / 16GB / 12.
set -Eeuo pipefail
NAME=$1; shift
export PGDATA=${PGROOT:-/scratch/work}/$NAME
SOCK=/tmp/pgsock_$NAME
mkdir -p "$SOCK"
if [ -d "$PGDATA" ]; then echo "exists: $PGDATA" >&2; exit 1; fi
initdb --username=grebi --auth=trust --no-locale --encoding=UTF8 -D "$PGDATA" >/dev/null
NPROC=$(nproc)
cat >> "$PGDATA/postgresql.conf" <<EOF
listen_addresses = ''
unix_socket_directories = '$SOCK'
shared_buffers = ${SHARED_BUFFERS:-4GB}
work_mem = ${WORK_MEM:-1GB}
maintenance_work_mem = ${MWM:-2GB}
max_wal_size = ${MAX_WAL:-16GB}
wal_level = minimal
max_wal_senders = 0
fsync = off
synchronous_commit = off
full_page_writes = off
checkpoint_completion_target = 0.9
autovacuum = off
max_connections = 200
max_worker_processes = $((NPROC + 4))
max_parallel_maintenance_workers = ${PAR_MAINT:-12}
effective_io_concurrency = 200
huge_pages = try
effective_cache_size = 64GB
default_toast_compression = 'lz4'
EOF
for line in "$@"; do echo "$line" >> "$PGDATA/postgresql.conf"; done
pg_ctl -D "$PGDATA" -l "$PGDATA/startup.log" start -o "-p 5433 -k $SOCK" >/dev/null
for i in $(seq 1 30); do pg_isready -q -h "$SOCK" -p 5433 -U grebi && break; sleep 1; done
createdb -h "$SOCK" -p 5433 -U grebi grebi
echo "started $NAME: psql -h $SOCK -p 5433 -U grebi grebi"
