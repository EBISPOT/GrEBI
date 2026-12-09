#!/bin/bash
# Edges table only, on a RAM disk (so that this machine's slow SSD is out of the
# picture): COPY FREEZE as the loader does it, then the loader's nine edge index
# statements one at a time. Inside pgdirect-pg.
#
#   edges_only.sh NAME build|replica [time_indexes.py args...]
#
# build   = create_postgres.nf's settings (wal_level=minimal, fsync=off ...)
# replica = WAL as a serving/managed server has it (wal_level=replica, fsync=on,
#           full_page_writes=on, synchronous_commit=on); the load is then run as
#           the external path runs it: DROP, BEGIN, CREATE, COPY FREEZE, COMMIT.
set -Eeuo pipefail
NAME=$1; MODE=$2; shift 2
export PGROOT=/dev/shm
if [ "$MODE" = replica ]; then
  CONF=("wal_level = replica" "fsync = on" "synchronous_commit = on" "full_page_writes = on" "max_wal_size = 2GB" "max_wal_senders = 0")
else
  CONF=("max_wal_size = 2GB")
fi
SHARED_BUFFERS=${SHARED_BUFFERS:-4GB} MWM=${MWM:-2GB} /scratch/scripts/pg_init.sh "$NAME" "${CONF[@]}" 2>/dev/null
export PGHOST=/tmp/pgsock_$NAME PGPORT=5433 PGUSER=grebi PGDATABASE=grebi
cd /scratch/work/synth
COLS=$(paste -sd, postgres_edges_columns_synth_000000.txt)
{
  echo "BEGIN; CREATE TABLE \"edges_synth\" ($COLS) WITH (fillfactor=100);"
  for f in postgres_edges_synth_*.pgbin; do echo "\\copy \"edges_synth\" FROM '$PWD/$f' WITH (FORMAT binary, FREEZE)"; done
  echo "COMMIT;"
} > /tmp/copy_edges.sql
t0=$(date +%s.%N); psql -v ON_ERROR_STOP=1 -q -f /tmp/copy_edges.sql; t1=$(date +%s.%N)
python3 -c "print('$NAME ($MODE): COPY FREEZE edges %.1f s' % ($t1 - $t0))"
psql -q -c "CREATE EXTENSION vector; CREATE EXTENSION pg_trgm; CREATE TABLE nodes_synth (\"grebi:nodeId\" text, \"grebi:name\" text, \"grebi:type\" text[], \"grebi:datasources\" text[], \"grebi:sourceIds\" text[], \"ols:curie\" text, \"grebi:curie\" text); CREATE TABLE blobs_synth (id bytea); CREATE TABLE autocomplete_synth (label text); CREATE TABLE matq_synth_q1 (row_number int, disease_nid text, gene_nid text);"
python3 /scratch/scripts/time_indexes.py /scratch/notes/idx_$NAME.tsv --only "idx_edges" "$@"
psql -At -c "select 'WAL written: ' || pg_size_pretty(pg_current_wal_lsn() - '0/0'::pg_lsn)"
