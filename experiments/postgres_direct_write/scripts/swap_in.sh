#!/bin/bash
# The hybrid, end to end: the SERVER creates the empty edges table and its
# eight btree indexes (so the catalogs, relfilenodes, TOAST table are its own),
# is stopped, the relation files written by pgdirect_toy are put in place of
# the empty relfilenodes, and the server is started again and checked.
#
# Inside pgdirect-pg:  swap_in.sh  [DIRECT_DIR=/scratch/work/direct_edges] [SYNTH=/scratch/work/synth]
# Leaves the cluster "direct" running; log to stdout.
set -Eeuo pipefail
DIRECT=${1:-/scratch/work/direct_edges}
SYNTH=${2:-/scratch/work/synth}
NAME=direct
PGDATA=/scratch/work/$NAME
SG=synth

MWM=${MWM:-2GB} /scratch/scripts/pg_init.sh $NAME 2>/dev/null
export PGHOST=/tmp/pgsock_$NAME PGPORT=5433 PGUSER=grebi PGDATABASE=grebi
PSQL="psql -v ON_ERROR_STOP=1 -q"

echo "== 1. the server creates the empty table and indexes (and a COPY-loaded reference copy)"
COLS=$(paste -sd, "$SYNTH/postgres_edges_columns_${SG}_000000.txt")
$PSQL -c "CREATE EXTENSION amcheck; CREATE EXTENSION pageinspect; CREATE EXTENSION pg_visibility;"
$PSQL -c "CREATE TABLE \"edges_$SG\" ($COLS) WITH (fillfactor=100);"
# the loader's own index statements for the edges table, btree ones only
REPO=${REPO:-/repo} python3 - "$SG" "$SYNTH" > /tmp/idx_stmts.sql <<'EOF'
import os, sys
sys.path.insert(0, os.environ["REPO"] + "/dataload/nextflow/processes/08_create_postgres")
import load_postgres as lp
got = {}
lp.run_index_statements = lambda sg, stmts, *a: got.update(stmts=stmts)
lp.create_indexes_for_subgraph(sys.argv[1], f"{sys.argv[2]}/postgres_nodes_columns_{sys.argv[1]}_000000.txt")
for s in got["stmts"]:
    if f'ON "edges_{sys.argv[1]}"' in s and "USING gin" not in s:
        print(s)
EOF
cat /tmp/idx_stmts.sql | sed 's/^/   /'
$PSQL -f /tmp/idx_stmts.sql
# reference: the same rows through COPY FREEZE, and the same indexes built by the server
{
  echo "BEGIN; CREATE TABLE edges_ref ($COLS) WITH (fillfactor=100);"
  for f in "$SYNTH"/postgres_edges_${SG}_*.pgbin; do echo "\\copy edges_ref FROM '$f' WITH (FORMAT binary, FREEZE)"; done
  echo "COMMIT;"
  sed -e "s/\"idx_edges_${SG}_/\"idx_ref_/" -e "s/ON \"edges_$SG\"/ON edges_ref/" /tmp/idx_stmts.sql
} | $PSQL
$PSQL -c "CHECKPOINT;"

echo "== 2. where the server put them"
$PSQL -At -F ' ' -c "select c.relname, pg_relation_filepath(c.oid) from pg_class c where c.relname = 'edges_$SG' or c.relname like 'idx_edges_${SG}_%' order by 1" | tee /tmp/paths.txt

echo "== 3. stop the server, swap the files in"
pg_ctl -D $PGDATA stop -m fast >/dev/null
while read -r rel path; do
  if [ "$rel" = "edges_$SG" ]; then
    for f in "$DIRECT"/heap "$DIRECT"/heap.*; do
      [ -e "$f" ] || continue     # a heap of under 1 GB is one file
      suffix=${f#"$DIRECT"/heap}
      cp "$f" "$PGDATA/$path$suffix"
    done
    cp "$DIRECT/heap_vm" "$PGDATA/${path}_vm"
  else
    cp "$DIRECT/idx_${rel#idx_edges_${SG}_}" "$PGDATA/$path"
  fi
done < /tmp/paths.txt

echo "== 4. offline checksum verification of the whole cluster (pg_checksums --check)"
pg_checksums --check -D $PGDATA | tail -4

echo "== 5. start the server"
pg_ctl -D $PGDATA -l $PGDATA/startup.log start -o "-p 5433 -k /tmp/pgsock_$NAME" >/dev/null
for i in $(seq 1 30); do pg_isready -q && break; sleep 1; done
$PSQL -c "ANALYZE \"edges_$SG\"; ANALYZE edges_ref;"
psql -At -F ' ' -c "select relname, relpages, reltuples::bigint, relallvisible, relallfrozen from pg_class where relname in ('edges_$SG','edges_ref') order by 1"

echo "== 6. same rows as the COPY-loaded table (count and an order-independent hash of every row)"
psql -At -F ' ' -c "select 'direct', count(*), sum(hashtext(e::text)::bigint) from \"edges_$SG\" e" -c "select 'copy  ', count(*), sum(hashtext(e::text)::bigint) from edges_ref e"

echo "== 7. amcheck: verify_heapam (rows returned = problems found)"
psql -At -c "select count(*) from verify_heapam('\"edges_$SG\"', check_toast => true)"
echo "== 8. pg_visibility: tuples that contradict the all-frozen / all-visible bits; and the map summary"
psql -At -F ' ' -c "select count(*) from pg_check_frozen('\"edges_$SG\"')" -c "select count(*) from pg_check_visible('\"edges_$SG\"')" -c "select * from pg_visibility_map_summary('\"edges_$SG\"')"

echo "== 9. amcheck on each index: bt_index_check(heapallindexed) and bt_index_parent_check(heapallindexed, rootdescend)"
for ix in $(cut -d' ' -f1 /tmp/paths.txt | grep idx_); do
  psql -v ON_ERROR_STOP=1 -At -c "select bt_index_check('\"$ix\"', true)" -c "select bt_index_parent_check('\"$ix\"', true, true)" >/dev/null && echo "   $ix: ok"
done

echo "== 10. forced index scans agree with the reference table"
psql -v ON_ERROR_STOP=1 -At -F ' ' <<EOF
set enable_seqscan = off; set enable_bitmapscan = off; set max_parallel_workers_per_gather = 0;
explain (costs off) select "grebi:fromNodeId" from "edges_$SG" where "grebi:toNodeId" = 'biogrid:000000007' and "grebi:type" = 'biolink:broad_match';
explain (analyze, costs off, timing off, summary off, buffers off) select "grebi:type", "grebi:datasources" from "edges_$SG" where "grebi:toNodeId" = 'biogrid:000000007';
-- 2000 keys of each kind, looked up through each index of both tables
with keys as (select "grebi:edgeId" k from edges_ref tablesample system (0.05) limit 2000)
select 'edgeId', count(*), sum(hashtext(d::text)::bigint) = sum(hashtext(r::text)::bigint) from keys,
  lateral (select * from "edges_$SG" where "grebi:edgeId" = k) d, lateral (select * from edges_ref where "grebi:edgeId" = k) r;
with keys as (select distinct "grebi:toNodeId" k from edges_ref tablesample system (0.05) limit 2000)
select 'toNodeId', (select count(*) from keys, lateral (select 1 from "edges_$SG" where "grebi:toNodeId" = k) d),
                   (select count(*) from keys, lateral (select 1 from edges_ref where "grebi:toNodeId" = k) r);
with keys as (select distinct "grebi:fromNodeId" k from edges_ref tablesample system (0.05) limit 2000)
select 'fromNodeId', (select count(*) from keys, lateral (select 1 from "edges_$SG" where "grebi:fromNodeId" = k) d),
                     (select count(*) from keys, lateral (select 1 from edges_ref where "grebi:fromNodeId" = k) r);
select 'type', (select count(*) from "edges_$SG" where "grebi:type" = 'biolink:type_150'), (select count(*) from edges_ref where "grebi:type" = 'biolink:type_150');
select 'broad_match_to', (select count(*) from "edges_$SG" where "grebi:toNodeId" < 'chebi' and "grebi:type" = 'biolink:broad_match'),
                         (select count(*) from edges_ref where "grebi:toNodeId" < 'chebi' and "grebi:type" = 'biolink:broad_match');
-- whole-index order: every index walked in order must give the same key sequence as the reference
select 'ordered walk toNodeId_type', (select md5(string_agg("grebi:toNodeId" || "grebi:type", '')) from (select "grebi:toNodeId", "grebi:type" from "edges_$SG" order by 1, 2) s)
     = (select md5(string_agg("grebi:toNodeId" || "grebi:type", '')) from (select "grebi:toNodeId", "grebi:type" from edges_ref order by 1, 2) s);
EOF

echo "== 11. byte comparison: the server builds the same eight indexes on the swapped-in heap; its files against the Rust-written ones"
sed -e "s/\"idx_edges_${SG}_/\"idx_srv_/" /tmp/idx_stmts.sql | $PSQL
$PSQL -c "CHECKPOINT;"
for ix in edgeId fromNodeId toNodeId type broad_match_to broad_match_from toNodeId_type fromNodeId_type; do
  a=$PGDATA/$(psql -At -c "select pg_relation_filepath('\"idx_edges_${SG}_$ix\"')")
  b=$PGDATA/$(psql -At -c "select pg_relation_filepath('\"idx_srv_$ix\"')")
  echo "   idx $ix: $(python3 /scratch/scripts/compare_files.py index "$a" "$b" || true)"
done
a=$PGDATA/$(psql -At -c "select pg_relation_filepath('\"edges_$SG\"')")
b=$PGDATA/$(psql -At -c "select pg_relation_filepath('edges_ref')")
echo "   heap against the COPY FREEZE heap: $(python3 /scratch/scripts/compare_files.py heap "$a" "$b" || true)"
echo "   visibility map: $(python3 /scratch/scripts/compare_files.py index "${a}_vm" "${b}_vm" || true)  (the COPY one covers its extra zero pages)"

echo "== 12. the table is an ordinary table afterwards: the server builds the GIN index on it, and it takes writes"
psql -v ON_ERROR_STOP=1 -At -F ' ' <<EOF
\timing on
CREATE INDEX "idx_edges_${SG}_datasources_gin" ON "edges_$SG" USING gin ("grebi:datasources");
\timing off
select 'gin_index_check', gin_index_check('"idx_edges_${SG}_datasources_gin"');
insert into "edges_$SG" ("grebi:edgeId","grebi:type","grebi:fromNodeId","grebi:toNodeId","grebi:datasources") values ('new','biolink:broad_match','a:1','b:2','{X}');
update "edges_$SG" set "grebi:type" = 'changed' where "grebi:edgeId" = (select "grebi:edgeId" from edges_ref limit 1);
delete from "edges_$SG" where "grebi:edgeId" = (select "grebi:edgeId" from edges_ref offset 5 limit 1);
vacuum "edges_$SG";
select 'after writes: verify_heapam problems', count(*) from verify_heapam('"edges_$SG"');
select 'after writes: bt_index_check', bt_index_check('"idx_edges_${SG}_edgeId"', true), bt_index_check('"idx_edges_${SG}_toNodeId_type"', true);
select 'rows', count(*) from "edges_$SG";
EOF
echo "== done"
