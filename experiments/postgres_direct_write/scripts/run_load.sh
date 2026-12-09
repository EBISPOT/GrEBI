#!/bin/bash
# One timed run of the real loader (load_postgres.py base --local, then queries)
# on the synthetic table files, in a fresh scratch cluster. Inside pgdirect-pg.
#
#   run_load.sh NAME [loader args, e.g. --parallel-workers 4 --maintenance-work-mem 1GB]
#
# Environment: as pg_init.sh (MWM, SHARED_BUFFERS, PAR_MAINT ...), plus
#   SYNTH   directory of table files (default /scratch/work/synth)
#   LOADER  path of load_postgres.py (default: the checkout's, mounted at $REPO, default /repo)
#   EXTRA_CONF  newline-separated postgresql.conf lines
# Log: /scratch/notes/load_NAME.log ; the cluster is left running as NAME.
set -Eeuo pipefail
NAME=$1; shift
SYNTH=${SYNTH:-/scratch/work/synth}
LOADER=${LOADER:-${REPO:-/repo}/dataload/nextflow/processes/08_create_postgres/load_postgres.py}
LOG=/scratch/notes/load_$NAME.log
mapfile -t CONF <<< "${EXTRA_CONF:-}"
/scratch/scripts/pg_init.sh "$NAME" "${CONF[@]}" 2>/dev/null
export PGHOST=/tmp/pgsock_$NAME PGPORT=5433 PGUSER=grebi PGDATABASE=grebi
export GREBI_PREFIX_MAP_PATH=/opt/grebi_dataload/prefix_maps/prefix_map_normalise.json
cd "$SYNTH"
{
  echo "# $NAME: $(date -u +%FT%TZ) MWM=${MWM:-2GB} SHARED_BUFFERS=${SHARED_BUFFERS:-4GB} PAR_MAINT=${PAR_MAINT:-12} args: $*"
  echo "# extra conf: ${EXTRA_CONF:-}"
  t0=$(date +%s.%N)
  python3 -u "$LOADER" base --local "$@"
  t1=$(date +%s.%N)
  python3 -u "$LOADER" queries --dir . "$@"
  t2=$(date +%s.%N)
  python3 -c "print(\"# TOTAL base %.1f s, queries %.1f s\" % ($t1 - $t0, $t2 - $t1))"
  psql -At -F $'\t' -c "select c.relname, c.relkind, am.amname, pg_relation_size(c.oid), c.reltuples::bigint from pg_class c left join pg_am am on am.oid=c.relam where c.relnamespace=2200 and c.relkind in ('r','i') order by c.relkind desc, c.relname" | sed 's/^/# SIZE\t/'
  psql -At -c "select 'toast of ' || c.relname || E'\t' || pg_relation_size(c.reltoastrelid) from pg_class c where c.relnamespace=2200 and c.relkind='r' and c.reltoastrelid<>0" | sed 's/^/# TOAST\t/'
} > "$LOG" 2>&1 || { tail -5 "$LOG"; exit 1; }
grep -E "committed in|done \(|^# TOTAL|Indexes for" "$LOG" | grep -v "^    \[.*\.\.\.$" || true
