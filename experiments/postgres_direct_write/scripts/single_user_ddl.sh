#!/bin/bash
# single_user_ddl.sh: can the catalogs of a GrEBI database be made without a
# server? initdb, then `postgres --single` (no postmaster, no port: it reads
# statements from stdin and exits) for the database, the extensions, the empty
# tables and every kind of index load_postgres.py creates. The relation file
# paths are written out with a server-side COPY. A normal server is then
# started on the directory once, only to look at what single-user mode left.
#
# From this directory (nothing is left running; the cluster it makes is under work/):
#   docker run --rm --name pgdirect-single -u $(id -u):$(id -g) -v "$PWD":/scratch \
#       --entrypoint bash ghcr.io/ebispot/grebi_combined:dev /scratch/scripts/single_user_ddl.sh
set -e
D=/scratch/work/single_test
rm -rf $D; mkdir -p $D
echo "grebi:x:$(id -u):$(id -g)::/tmp:/bin/bash" >> /etc/passwd
postgres --version
initdb --username=grebi --auth=trust --no-locale --encoding=UTF8 -D $D/pg > $D/initdb.log 2>&1
echo "== 1. single-user: the database"
echo 'CREATE DATABASE grebi;' | postgres --single -D $D/pg postgres > $D/single_db.out 2>&1; echo "exit $?"
echo "== 2. single-user: extensions, empty tables, every kind of index, the file paths"
SECONDS=0
postgres --single -D $D/pg grebi > $D/single_ddl.out 2>&1 <<'SQL'
CREATE EXTENSION vector;
CREATE EXTENSION pg_trgm;
CREATE TABLE "edges_t" ("grebi:edgeId" TEXT, "grebi:fromNodeId" TEXT, "grebi:toNodeId" TEXT, "grebi:type" TEXT, "grebi:datasources" TEXT[], "biolink:knowledge_level" TEXT[]) WITH (fillfactor=100);
CREATE TABLE "nodes_t" ("grebi:nodeId" TEXT, "grebi:name" TEXT, "grebi:type" TEXT[], "grebi:datasources" TEXT[], "grebi:sourceIds" TEXT[], "ols:curie" TEXT, "grebi:curie" TEXT, "embedding:model-a" vector(512)) WITH (fillfactor=100);
CREATE TABLE "blobs_t" (id bytea NOT NULL, json bytea NOT NULL);
CREATE TABLE "autocomplete_t" (label TEXT NOT NULL) WITH (fillfactor=100);
CREATE INDEX "idx_edges_t_edgeId" ON "edges_t" USING btree ("grebi:edgeId");
CREATE INDEX "idx_edges_t_fromNodeId" ON "edges_t" USING btree ("grebi:fromNodeId");
CREATE INDEX "idx_edges_t_toNodeId" ON "edges_t" USING btree ("grebi:toNodeId");
CREATE INDEX "idx_edges_t_type" ON "edges_t" USING btree ("grebi:type");
CREATE INDEX "idx_edges_t_datasources_gin" ON "edges_t" USING gin ("grebi:datasources");
CREATE INDEX "idx_edges_t_broad_match_to" ON "edges_t" ("grebi:toNodeId") INCLUDE ("grebi:fromNodeId") WHERE "grebi:type" = 'biolink:broad_match';
CREATE INDEX "idx_edges_t_broad_match_from" ON "edges_t" ("grebi:fromNodeId") INCLUDE ("grebi:toNodeId") WHERE "grebi:type" = 'biolink:broad_match';
CREATE INDEX "idx_edges_t_toNodeId_type" ON "edges_t" ("grebi:toNodeId", "grebi:type") INCLUDE ("grebi:datasources");
CREATE INDEX "idx_edges_t_fromNodeId_type" ON "edges_t" ("grebi:fromNodeId", "grebi:type") INCLUDE ("grebi:datasources");
CREATE INDEX "idx_nodes_t_nodeId" ON "nodes_t" USING btree ("grebi:nodeId");
CREATE INDEX "idx_nodes_t_curie" ON "nodes_t" USING btree ("ols:curie");
CREATE INDEX "idx_nodes_t_grebi_curie" ON "nodes_t" USING btree ("grebi:curie");
CREATE INDEX "idx_nodes_t_name" ON "nodes_t" USING btree ("grebi:name");
CREATE INDEX "idx_nodes_t_name_trgm" ON "nodes_t" USING gin ("grebi:name" gin_trgm_ops);
CREATE INDEX "idx_nodes_t_name_lower" ON "nodes_t" USING btree (lower("grebi:name"));
CREATE INDEX "idx_nodes_t_type_gin" ON "nodes_t" USING gin ("grebi:type");
CREATE INDEX "idx_nodes_t_datasources_gin" ON "nodes_t" USING gin ("grebi:datasources");
CREATE INDEX "idx_nodes_t_sourceIds_gin" ON "nodes_t" USING gin (("grebi:sourceIds"::varchar(255)[]));
CREATE INDEX "idx_nodes_t_embedding_model_a" ON "nodes_t" USING hnsw ("embedding:model-a" vector_cosine_ops);
ALTER TABLE "blobs_t" ADD PRIMARY KEY (id);
CREATE INDEX "idx_autocomplete_t_trgm" ON "autocomplete_t" USING gin (label gin_trgm_ops);
COPY (SELECT c.relname, c.relkind, am.amname, pg_relation_filepath(c.oid) FROM pg_class c LEFT JOIN pg_am am ON am.oid = c.relam WHERE c.relnamespace = 'public'::regnamespace OR c.oid IN (SELECT reltoastrelid FROM pg_class WHERE relnamespace = 'public'::regnamespace) OR c.oid IN (SELECT indexrelid FROM pg_index WHERE indrelid IN (SELECT reltoastrelid FROM pg_class WHERE relnamespace = 'public'::regnamespace)) ORDER BY c.relkind DESC, c.relname) TO '/scratch/work/single_test/paths.tsv';
ANALYZE;
SQL
echo "exit $? in ${SECONDS}s"
grep -c "ERROR" $D/single_ddl.out || true
grep "ERROR\|FATAL\|PANIC" $D/single_ddl.out $D/single_db.out | head -5 || true
echo "== 3. what was written, and whether the files are there"
cat $D/paths.tsv
while IFS=$'\t' read -r name kind am path; do [ -f "$D/pg/$path" ] || echo "MISSING $name $path"; done < $D/paths.tsv
echo "relations listed: $(wc -l < $D/paths.tsv); listening sockets or pid file after single-user mode: $(ls $D/pg/postmaster.pid 2>/dev/null | wc -l)"
echo "== 4. a normal server on the directory, to look"
pg_ctl -D $D/pg -l $D/server.log -o "-c listen_addresses='' -k /tmp" -w start > /dev/null
psql -h /tmp -U grebi -d grebi -At -c "SELECT count(*) AS indexes, bool_and(indisvalid) AS all_valid FROM pg_index WHERE indrelid IN (SELECT oid FROM pg_class WHERE relnamespace = 'public'::regnamespace)" \
    -c "SELECT extname, extversion FROM pg_extension ORDER BY 1" \
    -c "SELECT (SELECT count(*) FROM edges_t), (SELECT count(*) FROM nodes_t), (SELECT count(*) FROM blobs_t)" \
    -c "CREATE EXTENSION amcheck" -c "SELECT bt_index_check('\"idx_edges_t_toNodeId_type\"'::regclass)" \
    -c "SELECT datcollate, datctype, pg_encoding_to_char(encoding) FROM pg_database WHERE datname = 'grebi'" \
    -c "SHOW data_checksums"
pg_ctl -D $D/pg -m fast -w stop > /dev/null
echo "== done"
