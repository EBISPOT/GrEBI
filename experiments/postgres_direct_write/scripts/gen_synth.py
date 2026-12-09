#!/usr/bin/env python3
"""
Synthesise GrEBI-shaped table files (PGCOPY binary, what the grebi_make_postgres_*
crates write) for timing the loader on something bigger than the test graphs.

Runs INSIDE the pgdirect-pg container against a scratch server (PGHOST etc. set):
the rows are computed by SQL (generate_series + hash functions, deterministic)
and written by server-side COPY ... TO file (FORMAT binary), several shards at
once. Output goes to OUT (default /scratch/work/synth), named exactly as the
loader's globs expect for a subgraph called "synth".

Shapes (taken from the test_gwas build's rows and the writers' column lists):
  edges  E rows, in fromNodeId order (as the real files are: the test build's
         edges follow the node order), 8 fixed columns + 60 TEXT[] property
         columns of which 5 are non-null per row; _refs ~520 bytes of text;
         edgeId 40 hex chars, unique, random order; toNodeId skewed (u^3);
         type: 200 values skewed, 1% 'biolink:broad_match'.
  nodes  M rows in nodeId order; a third have a name (3-9 words from a word
         list taken from the repo's docs); type/datasources/sourceIds arrays;
         two vector(512) embedding columns on EMB_SHARE of the rows.
  blobs  one row per edge and per node: id bytea, json bytea (~250-700 bytes,
         2% of 3-6 kB so that TOAST is exercised), STORAGE EXTERNAL in the table.
  autocomplete  the distinct names, sorted.
  matq   Q rows: row_number, two node columns (_nid, _name), a datasources
         array, a float, payload bytea ~500 bytes.
"""
import os, subprocess, sys, re, glob
from concurrent.futures import ThreadPoolExecutor

E = int(os.environ.get("E", 6_000_000))
M = int(os.environ.get("M", 3_000_000))
Q = int(os.environ.get("Q", 3_000_000))
EMB_SHARE = float(os.environ.get("EMB_SHARE", 0.08))
SHARDS = int(os.environ.get("SHARDS", 8))
OUT = os.environ.get("OUT", "/scratch/work/synth")
NPROP = 60
os.makedirs(OUT, exist_ok=True)

def psql(sql):
    p = subprocess.run(["psql", "-v", "ON_ERROR_STOP=1", "-q"], input=sql, text=True, capture_output=True)
    if p.returncode != 0:
        sys.exit("psql failed: " + p.stderr[:2000])
    return p.stdout

# --- a word list from the repo's own docs and test data (the checkout is mounted at $REPO, default /repo)
REPO = os.environ.get("REPO", "/repo")
words = set()
for f in glob.glob(f"{REPO}/docs/*.md") + glob.glob(f"{REPO}/query_templates/**/*.yaml", recursive=True) \
        + glob.glob(f"{REPO}/tests/data/**/*", recursive=True):
    if os.path.isfile(f) and os.path.getsize(f) < 5_000_000:
        try:
            words.update(w for w in re.findall(r"[A-Za-z][A-Za-z0-9\-]{2,14}", open(f, errors="ignore").read()))
        except Exception:
            pass
words = sorted(words)[:20000]
with open(f"{OUT}/words.txt", "w") as f:
    f.write("\n".join(words) + "\n")
print(f"{len(words)} words", flush=True)

prefixes = sorted(["biogrid", "chebi", "chembl", "cl", "clinvar", "dbsnp", "doid", "ec", "efo", "ensembl", "flybase",
                   "gcst", "go", "gwas", "hgnc", "hp", "impc", "interpro", "kegg", "mesh", "mgi", "mondo", "mp",
                   "ncbigene", "ncbitaxon", "ncit", "omim", "orphanet", "otar", "pdb", "pfam", "pmid", "pr", "reactome",
                   "rgd", "rhea", "so", "uberon", "uniprot", "zfin"])
P = len(prefixes)
prop_cols = ",".join(
    f"CASE WHEN ((i/12 + {j}) % 12) = 0 THEN ARRAY[substr(md5((i*61+{j})::text), 1, {12 + j % 10})] END AS p{j:02d}"
    for j in range(1, NPROP + 1))

setup = f"""
DROP TABLE IF EXISTS words;
CREATE TABLE words (n serial primary key, w text);
\\copy words(w) from '{OUT}/words.txt'
CREATE OR REPLACE FUNCTION u01(x bigint) RETURNS double precision LANGUAGE sql IMMUTABLE PARALLEL SAFE AS
  $$ SELECT (hashint8(x)::bigint + 2147483648) / 4294967296.0 $$;
CREATE OR REPLACE FUNCTION node_id(k bigint) RETURNS text LANGUAGE sql IMMUTABLE PARALLEL SAFE AS
  $$ SELECT (ARRAY[{",".join("'" + p + "'" for p in prefixes)}])[1 + (k * {P} / {M})] || ':' || lpad(k::text, 9, '0') $$;
CREATE OR REPLACE FUNCTION word(x bigint) RETURNS text LANGUAGE sql STABLE PARALLEL SAFE AS
  $$ SELECT w FROM words WHERE n = 1 + (abs(hashint8(x)) % {len(words)}) $$;
CREATE OR REPLACE FUNCTION node_name(k bigint) RETURNS text LANGUAGE sql STABLE PARALLEL SAFE AS
  $$ SELECT CASE WHEN k % 3 = 0 THEN
       (SELECT string_agg(word(k * 16 + g), ' ') FROM generate_series(1, 3 + (abs(hashint8(k)) % 7)::int) g) END $$;
CREATE OR REPLACE FUNCTION edge_id(i bigint) RETURNS text LANGUAGE sql IMMUTABLE PARALLEL SAFE AS
  $$ SELECT md5(i::text) || substr(md5((i + 7)::text), 1, 8) $$;
CREATE OR REPLACE FUNCTION edge_type(i bigint) RETURNS text LANGUAGE sql IMMUTABLE PARALLEL SAFE AS
  $$ SELECT CASE WHEN abs(hashint8(i * 3 + 1)) % 100 = 0 THEN 'biolink:broad_match'
            ELSE 'biolink:type_' || lpad(floor(200 * power(u01(i * 5 + 2), 3))::int::text, 3, '0') END $$;
CREATE OR REPLACE FUNCTION ds(x bigint) RETURNS text LANGUAGE sql IMMUTABLE PARALLEL SAFE AS
  $$ SELECT 'Datasource.' || lpad(floor(60 * power(u01(x), 2))::int::text, 2, '0') $$;
CREATE EXTENSION IF NOT EXISTS vector;
"""
psql(setup)

def edges_shard(s):
    lo, hi = s * E // SHARDS, (s + 1) * E // SHARDS
    sql = f"""
    COPY (SELECT edge_id(i) AS "grebi:edgeId", edge_type(i) AS "grebi:type",
                 node_id(i / 12 * {M} / ({E} / 12 + 1)) AS "grebi:fromNodeId",
                 node_id(floor({M} * power(u01(i * 7 + 3), 3))::bigint) AS "grebi:toNodeId",
                 CASE WHEN i % 5 = 0 THEN ARRAY[ds(i / 12), ds(i * 11 + 5)] ELSE ARRAY[ds(i / 12)] END AS "grebi:datasources",
                 'synth'::text AS "grebi:subgraph",
                 '{{"from":{{"grebi:nodeId":"' || node_id(i / 12 * {M} / ({E} / 12 + 1)) || '","grebi:datasources":["' || ds(i / 12)
                   || '"],"grebi:name":["' || repeat(md5(i::text), 6) || '"]}},"to":{{"grebi:name":["' || repeat(md5((i+1)::text), 7) || '"]}}}}' AS "_refs",
                 ARRAY[node_id(i / 12 * {M} / ({E} / 12 + 1))] AS "grebi:fromSourceIds",
                 {prop_cols}
          FROM generate_series({lo}::bigint, {hi - 1}::bigint) i)
    TO '{OUT}/postgres_edges_synth_{s:06d}.pgbin' (FORMAT binary);
    """
    psql(sql)

def nodes_shard(s):
    lo, hi = s * M // SHARDS, (s + 1) * M // SHARDS
    emb_every = int(round(1 / EMB_SHARE))
    emb = "CASE WHEN k % {every} = {off} THEN (SELECT array_agg(u01(k * 1024 + d + {salt}) - 0.5) FROM generate_series(1, 512) d)::vector(512) END"
    sql = f"""
    COPY (SELECT node_id(k) AS "grebi:nodeId", node_name(k) AS "grebi:name",
                 CASE WHEN k % 4 = 0 THEN ARRAY['biolink:Class' || (abs(hashint8(k)) % 80), 'biolink:NamedThing']
                      ELSE ARRAY['biolink:Class' || (abs(hashint8(k)) % 80)] END AS "grebi:type",
                 CASE WHEN k % 3 = 0 THEN ARRAY[ds(k), ds(k + 99991)] ELSE ARRAY[ds(k)] END AS "grebi:datasources",
                 CASE WHEN k % 2 = 0 THEN ARRAY[node_id(k), upper(node_id(k)), 'http://purl.example.org/' || md5(k::text)]
                      ELSE ARRAY[node_id(k)] END AS "grebi:sourceIds",
                 CASE WHEN k % 5 = 0 THEN upper(node_id(k)) ELSE '' END AS "ols:curie",
                 node_id(k) AS "grebi:curie",
                 {emb.format(every=emb_every, off=0, salt=0)} AS "embedding:llama-embed-nemotron-8b_pca512",
                 {emb.format(every=emb_every, off=0, salt=7777)} AS "embedding:text-embedding-3-small_pca512"
          FROM generate_series({lo}::bigint, {hi - 1}::bigint) k)
    TO '{OUT}/postgres_nodes_synth_{s:06d}.pgbin' (FORMAT binary);
    """
    psql(sql)

def blobs_shard(kind, s):
    n = E if kind == "edges" else M
    lo, hi = s * n // SHARDS, (s + 1) * n // SHARDS
    ident = "edge_id(i)" if kind == "edges" else "node_id(i)"
    sql = f"""
    COPY (SELECT convert_to({ident}, 'UTF8') AS id,
                 decode(repeat(md5(i::text), CASE WHEN i % 50 = 0 THEN 190 + (i % 190)::int ELSE 16 + (abs(hashint8(i)) % 28)::int END), 'hex') AS json
          FROM generate_series({lo}::bigint, {hi - 1}::bigint) i)
    TO '{OUT}/postgres_blobs_synth_{kind}_{s:06d}.pgbin' (FORMAT binary);
    """
    psql(sql)

def matq():
    sql = f"""
    COPY (SELECT (r + 1)::int AS row_number,
                 node_id(floor({M} * power(u01(r * 13 + 1), 2))::bigint) AS "disease_nid", 'name of ' || (r % 50000) AS "disease_name",
                 node_id((abs(hashint8(r * 17 + 2)) % {M})) AS "gene_nid", 'gene ' || (r % 20000) AS "gene_name",
                 ARRAY[ds(r)] AS "datasources", u01(r) AS "score",
                 convert_to(repeat(md5(r::text), 15), 'UTF8') AS payload
          FROM generate_series(0::bigint, {Q - 1}::bigint) r)
    TO '{OUT}/matq_synth_q1.pgbin' (FORMAT binary);
    """
    psql(sql)
    with open(f"{OUT}/matq_synth_q1.columns", "w") as f:
        f.write('row_number INT NOT NULL\n"disease_nid" TEXT\n"disease_name" TEXT\n"gene_nid" TEXT\n"gene_name" TEXT\n'
                '"datasources" TEXT[] NOT NULL DEFAULT \'{}\'\n"score" double precision\npayload BYTEA NOT NULL\n')
    with open(f"{OUT}/matq_synth_q1.json", "w") as f:
        f.write('{"table":"matq_synth_q1","id":"q1","subgraph":"synth","query_hash":"h1","kind":"standalone",'
                '"build":{"id":"synthbuild","name":"synth"},"num_results":%d}\n' % Q)
    with open(f"{OUT}/matq_synth_q1.indexes", "w") as f:
        f.write('CREATE INDEX "idx_matq_synth_q1_row" ON "matq_synth_q1" USING btree (row_number);\n'
                'CREATE INDEX "idx_matq_synth_q1_disease_nid" ON "matq_synth_q1" USING btree ("disease_nid");\n'
                'CREATE INDEX "idx_matq_synth_q1_gene_nid" ON "matq_synth_q1" USING btree ("gene_nid");\n')

with open(f"{OUT}/postgres_edges_columns_synth_000000.txt", "w") as f:
    f.write('"grebi:edgeId" TEXT\n"grebi:type" TEXT NOT NULL\n"grebi:fromNodeId" TEXT NOT NULL\n"grebi:toNodeId" TEXT NOT NULL\n'
            '"grebi:datasources" TEXT[] NOT NULL DEFAULT \'{}\'\n"grebi:subgraph" TEXT\n"_refs" TEXT\n"grebi:fromSourceIds" TEXT[] DEFAULT \'{}\'\n')
    for j in range(1, NPROP + 1):
        f.write(f'"synth:p{j:02d}" TEXT[]\n')
with open(f"{OUT}/postgres_nodes_columns_synth_000000.txt", "w") as f:
    f.write('"grebi:nodeId" TEXT\n"grebi:name" TEXT\n"grebi:type" TEXT[] NOT NULL DEFAULT \'{}\'\n"grebi:datasources" TEXT[] NOT NULL DEFAULT \'{}\'\n'
            '"grebi:sourceIds" TEXT[] DEFAULT \'{}\'\n"ols:curie" TEXT\n"grebi:curie" TEXT\n'
            '"embedding:llama-embed-nemotron-8b_pca512" vector(512)\n"embedding:text-embedding-3-small_pca512" vector(512)\n')

jobs = [(edges_shard, (s,)) for s in range(SHARDS)] + [(nodes_shard, (s,)) for s in range(SHARDS)] \
     + [(blobs_shard, ("edges", s)) for s in range(SHARDS)] + [(blobs_shard, ("nodes", s)) for s in range(SHARDS)] + [(matq, ())]
with ThreadPoolExecutor(max_workers=int(os.environ.get("JOBS", 16))) as ex:
    for fut in [ex.submit(fn, *args) for fn, args in jobs]:
        fut.result()

# autocomplete: the distinct names, as prepare_postgres_autocomplete makes them (sort -u), then the crate itself
psql(f"COPY (SELECT DISTINCT node_name(k) FROM generate_series(0::bigint, {M - 1}::bigint) k WHERE k % 3 = 0) TO '{OUT}/names.txt';")
subprocess.run(f"LC_ALL=C sort -u {OUT}/names.txt | grebi_make_postgres_autocomplete > {OUT}/autocomplete_synth_0.pgbin && rm {OUT}/names.txt",
               shell=True, check=True)
# metadata the loader reads for the partial name indexes: none qualify unless counts say so; give the real counts of two types
with open(f"{OUT}/synth_metadata.json", "w") as f:
    f.write('{"build":{"id":"synthbuild","name":"synth","session_id":"s","created":"2026-12-09"},"types":{},"node_counts_by_datasource":{}}\n')
print("done", flush=True)
