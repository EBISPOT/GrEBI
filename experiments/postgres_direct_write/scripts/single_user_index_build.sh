#!/bin/bash
# single_user_index_build.sh: does CREATE INDEX in single-user mode use parallel
# workers? The same table and index under `postgres --single` and under a
# normal server, with the server's own message about how it builds.
#
#   docker run --rm --name pgdirect-single -u $(id -u):$(id -g) -v "$PWD":/scratch \
#       --entrypoint bash ghcr.io/ebispot/grebi_combined:dev /scratch/scripts/single_user_index_build.sh
set -e
D=/scratch/work/single_test2
rm -rf $D; mkdir -p $D
echo "grebi:x:$(id -u):$(id -g)::/tmp:/bin/bash" >> /etc/passwd
initdb --username=grebi --auth=trust --no-locale --encoding=UTF8 -D $D/pg > $D/initdb.log 2>&1
echo "== single-user mode"
SECONDS=0
postgres --single -D $D/pg postgres > $D/single.out 2>&1 <<'SQL'
CREATE TABLE t AS SELECT 'node:' || g::text AS a, ARRAY['ds' || (g % 7)::text] AS d FROM generate_series(1, 3000000) g;
SET max_parallel_maintenance_workers = 4;
SET log_min_messages = debug1;
CREATE INDEX t_a ON t (a);
CREATE INDEX t_d ON t USING gin (d);
SQL
echo "exit $? in ${SECONDS}s"; grep -o "building index.*" $D/single.out | head -4; grep -c "ERROR" $D/single.out || true
echo "== a server, the same statements"
pg_ctl -D $D/pg -l $D/server.log -o "-c listen_addresses='' -k /tmp" -w start > /dev/null
psql -h /tmp -U grebi -d postgres -q -c "DROP INDEX t_a, t_d" -c "SET max_parallel_maintenance_workers = 4" -c "SET client_min_messages = debug1" -c "CREATE INDEX t_a ON t (a)" -c "CREATE INDEX t_d ON t USING gin (d)" 2>&1 | grep -o "building index.*" | head -4
pg_ctl -D $D/pg -m fast -w stop > /dev/null
echo "== done"
