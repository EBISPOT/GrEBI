#!/usr/bin/env python3
"""
Core PostgreSQL loading logic shared by both local (create_postgres.nf) and
external (populate_external_postgres) paths, and by everything that loads
query tables: the dataload, the update of queries between dataloads
(queries.nf) and the stack when it first starts.

The load has two halves:

  base     the graph itself (edges, nodes, blobs, autocomplete), the graph
           metadata with the build it is of, and the prefix map. A dataload
           makes it once.
  queries  the materialised query tables. Each is built, with its indexes,
           under a temporary name while the table it replaces goes on being
           served, and takes its place in one transaction together with its
           row of graph_queries, which is what the API serves the table from.
           Query tables are of a build, since their rows name nodes by its
           ids: a database of another build refuses them.

    load_postgres.py base [--local] [--parallel-workers N] [--maintenance-work-mem M]
    load_postgres.py queries [--dir DIR] [--prune] [--remove GRAPH:QUERY ...] [--force]
    load_postgres.py stamp --graph G --build build.json [--templates DIR]

Uses COPY ... WITH (FORMAT binary, FREEZE) by wrapping CREATE TABLE and all
COPY commands for each table in a single transaction.  FREEZE marks rows as
already frozen, skipping future VACUUM passes.

The actual COPY is done by piping psql scripts to `psql` subprocesses (no
Python DB driver needed).
"""
from __future__ import annotations

import glob
import hashlib
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def run_psql(script: str, label: str = "", psql_base: list[str] | None = None):
    """Pipe a SQL/psql script to psql -v ON_ERROR_STOP=1."""
    cmd = list(psql_base) if psql_base else ["psql", "-v", "ON_ERROR_STOP=1"]
    proc = subprocess.run(cmd, input=script, text=True, capture_output=True)
    if proc.returncode != 0:
        msg = proc.stderr.strip() or proc.stdout.strip()
        raise RuntimeError(f"psql failed ({label}): {msg}")
    if label:
        print(f"  {label} done.", flush=True)


def psql_query(sql: str, psql_base: list[str] | None = None) -> list[str]:
    """Run a single-column query and return its rows (psql -At)."""
    cmd = list(psql_base) if psql_base else ["psql", "-v", "ON_ERROR_STOP=1"]
    proc = subprocess.run(cmd + ["-At", "-c", sql], text=True, capture_output=True)
    if proc.returncode != 0:
        msg = proc.stderr.strip() or proc.stdout.strip()
        raise RuntimeError(f"psql query failed: {msg}")
    return [line for line in proc.stdout.splitlines() if line.strip()]


def sizeof_fmt(num: float) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if abs(num) < 1024:
            return f"{num:.1f}{unit}"
        num /= 1024
    return f"{num:.1f}PB"


# ---------------------------------------------------------------------------
# Table loader: CREATE + \copy FREEZE in one psql transaction
# ---------------------------------------------------------------------------

def load_table(
    table_name: str,
    create_sql: str,
    pgbin_files: list[Path],
    psql_base: list[str] | None = None,
    drop_existing: bool = False,
) -> None:
    """Load a single table: [DROP;] BEGIN, CREATE TABLE, \\copy FREEZE all files, COMMIT.

    The DROP (external postgres refresh) runs as its own autocommit statement
    BEFORE the load transaction. Inside the transaction the old table's files
    would only be unlinked at COMMIT, so old + new would coexist on disk for the
    whole COPY — for the xspecies edges table that peaks at ~2x 1.5TB and filled
    the 5TB dev server. Dropping first bounds the peak to (everything else + new).
    """
    if not pgbin_files:
        print(f"  {table_name}: no files, skipping.", flush=True)
        return

    total_bytes = sum(f.stat().st_size for f in pgbin_files)
    print(f"  {table_name}: {len(pgbin_files)} files, {sizeof_fmt(total_bytes)} total", flush=True)

    t0 = time.time()

    # Build a psql script: (autocommitted DROP) + single transaction with CREATE + \copy FREEZE
    lines = []
    if drop_existing:
        lines.append(f'DROP TABLE IF EXISTS "{table_name}" CASCADE;')
    lines += ["BEGIN;", create_sql]
    for pgbin in pgbin_files:
        abs_path = str(pgbin.resolve())
        lines.append(
            f'\\copy "{table_name}" FROM \'{abs_path}\' WITH (FORMAT binary, FREEZE)'
        )
    lines.append("COMMIT;")
    script = "\n".join(lines)

    for i, pgbin in enumerate(pgbin_files, 1):
        size = sizeof_fmt(pgbin.stat().st_size)
        print(f"    [{i}/{len(pgbin_files)}] {pgbin.name} ({size})", flush=True)

    cmd = list(psql_base) if psql_base else ["psql", "-v", "ON_ERROR_STOP=1"]
    proc = subprocess.run(cmd, input=script, text=True, capture_output=True)
    if proc.returncode != 0:
        msg = proc.stderr.strip() or proc.stdout.strip()
        raise RuntimeError(f"{table_name} load failed: {msg}")

    elapsed = time.time() - t0
    rate = total_bytes / elapsed / 1024 / 1024 if elapsed > 0 else 0
    print(f"  {table_name}: committed in {elapsed:.1f}s ({rate:.1f} MB/s)", flush=True)


# ---------------------------------------------------------------------------
# Discover subgraphs
# ---------------------------------------------------------------------------

def discover_subgraphs() -> list[str]:
    """Discover subgraph names from postgres_edges_*.pgbin filenames."""
    pattern = re.compile(r'^postgres_edges_(.*)_\d+\.pgbin$')
    subgraphs = set()
    for f in glob.glob("postgres_edges_*.pgbin"):
        m = pattern.match(os.path.basename(f))
        if m:
            subgraphs.add(m.group(1))
    result = sorted(subgraphs)
    if not result:
        raise RuntimeError("No postgres_edges_*.pgbin files found")
    return result


def list_query_tables(sg: str, psql_base: list[str] | None = None, known_graphs=()) -> list[str]:
    """Query tables that already exist in the database for this subgraph.

    Includes the pre-typed-table `materialised_queries_{sg}` so an upgrade from
    that layout reclaims its space. Matching is done in Python because LIKE
    treats the `_` in subgraph names as a wildcard.

    A table is a subgraph's by its name, matq_{sg}_{query}, and one subgraph's
    name can begin another's (ebi_monarch, ebi_monarch_xspecies). So a table
    is of the graph its row of graph_queries says; without a row, it is not
    this subgraph's if a longer graph name fits it too. The graphs known are
    those of graph_metadata and any given.
    """
    existing = psql_query(
        "select relname from pg_class "
        "where relkind = 'r' and pg_table_is_visible(oid) "
        "and (relname like 'matq!_%' escape '!' "
        "or relname like 'materialised!_queries!_%' escape '!')",
        psql_base,
    )
    named = [t for t in existing if t.startswith(f"matq_{sg}_")]
    if named:
        owner = {}
        if table_exists("graph_queries", psql_base):
            for row in psql_query("select table_name || E'\\t' || graph from graph_queries", psql_base):
                table, _, graph = row.partition("\t")
                owner[table] = graph
        longer = [g for g in set(graph_builds(psql_base)) | set(known_graphs) if g != sg and g.startswith(sg + "_")]
        named = [t for t in named
                 if (owner[t] == sg if t in owner else not any(t.startswith(f"matq_{g}_") for g in longer))]
    return named + [t for t in existing if t == f"materialised_queries_{sg}"]


# ---------------------------------------------------------------------------
# Index creation
# ---------------------------------------------------------------------------

# The characters of a source id its index holds. At four bytes a character
# they stay well under the 2,712 bytes a GIN key may be, whatever the id.
# GrebiPostgresClient.SOURCE_ID_KEYS is the same number.
SOURCE_ID_KEY_CHARS = 255

def create_indexes_for_subgraph(
    sg: str,
    nodes_cols_file: str,
    psql_base: list[str] | None = None,
    parallel_workers: int = 0,
    maintenance_work_mem: str = "",
):
    """Create the indexes of a subgraph's base tables (edges, nodes, blobs, autocomplete)."""

    stmts = []

    # Edge indexes
    stmts.append(f'CREATE INDEX "idx_edges_{sg}_edgeId" ON "edges_{sg}" USING btree ("grebi:edgeId");')
    stmts.append(f'CREATE INDEX "idx_edges_{sg}_fromNodeId" ON "edges_{sg}" USING btree ("grebi:fromNodeId");')
    stmts.append(f'CREATE INDEX "idx_edges_{sg}_toNodeId" ON "edges_{sg}" USING btree ("grebi:toNodeId");')
    stmts.append(f'CREATE INDEX "idx_edges_{sg}_type" ON "edges_{sg}" USING btree ("grebi:type");')
    stmts.append(f'CREATE INDEX "idx_edges_{sg}_datasources_gin" ON "edges_{sg}" USING gin ("grebi:datasources");')
    # Partial covering indexes for closure resolution at serving time
    # (GrebiPostgresClient.closureNodeIdSet). Two problems they solve:
    #
    #  - with only the plain toNodeId btree, Postgres heap-fetches EVERY edge
    #    touching the queried node just to filter by type (78s cold for a hub
    #    node with ~50k edges of other types);
    #  - without INCLUDE, reading the other endpoint still costs one random heap
    #    fetch per matched edge. An ontology root has ~80k descendants, so that
    #    is ~80k random reads into a 1.8TB heap: 55ms fully cached, 112s cold,
    #    which is what made efo:0000001 exceed the API's 30s timeout.
    #
    # With the endpoint INCLUDEd the lookup is an index-only scan over ~500MB
    # that stays resident, so a root closure costs the same as a leaf's.
    stmts.append(f'CREATE INDEX "idx_edges_{sg}_broad_match_to" ON "edges_{sg}" ("grebi:toNodeId") '
                 f'INCLUDE ("grebi:fromNodeId") '
                 f"WHERE \"grebi:type\" = 'biolink:broad_match';")
    stmts.append(f'CREATE INDEX "idx_edges_{sg}_broad_match_from" ON "edges_{sg}" ("grebi:fromNodeId") '
                 f'INCLUDE ("grebi:toNodeId") '
                 f"WHERE \"grebi:type\" = 'biolink:broad_match';")
    # Covering indexes for a node's edge counts, and for the facets and the
    # by-type order of its edge lists (GrebiPostgresClient.getEdgeCounts,
    # computeFacets). These read the type and datasources of EVERY edge of the
    # node; from the plain nodeId btrees that is one random heap fetch per
    # edge, and a hub has a great many: Alzheimer disease has a million
    # incoming edges once the OpenTargets evidence is loaded, and counting
    # them took minutes, warm or cold, against a second from the index.
    # INCLUDE switches btree deduplication off, so these are ~105 bytes an
    # edge (127GB each for 1.2 billion edges) where the plain ones are ~7.
    stmts.append(f'CREATE INDEX "idx_edges_{sg}_toNodeId_type" ON "edges_{sg}" ("grebi:toNodeId", "grebi:type") '
                 f'INCLUDE ("grebi:datasources");')
    stmts.append(f'CREATE INDEX "idx_edges_{sg}_fromNodeId_type" ON "edges_{sg}" ("grebi:fromNodeId", "grebi:type") '
                 f'INCLUDE ("grebi:datasources");')

    # Node indexes
    stmts.append(f'CREATE INDEX "idx_nodes_{sg}_nodeId" ON "nodes_{sg}" USING btree ("grebi:nodeId");')
    stmts.append(f'CREATE INDEX "idx_nodes_{sg}_curie" ON "nodes_{sg}" USING btree ("ols:curie");')
    stmts.append(f'CREATE INDEX "idx_nodes_{sg}_grebi_curie" ON "nodes_{sg}" USING btree ("grebi:curie");')
    stmts.append(f'CREATE INDEX "idx_nodes_{sg}_name" ON "nodes_{sg}" USING btree ("grebi:name");')
    stmts.append(f'CREATE INDEX "idx_nodes_{sg}_name_trgm" ON "nodes_{sg}" USING gin ("grebi:name" gin_trgm_ops);')
    # The lookup's opt-in name match is lower("grebi:name") = ANY(...), which
    # only an index on that expression serves; without it the match scanned
    # the table and timed out.
    stmts.append(f'CREATE INDEX "idx_nodes_{sg}_name_lower" ON "nodes_{sg}" USING btree (lower("grebi:name"));')
    stmts.append(f'CREATE INDEX "idx_nodes_{sg}_type_gin" ON "nodes_{sg}" USING gin ("grebi:type");')
    stmts.append(f'CREATE INDEX "idx_nodes_{sg}_datasources_gin" ON "nodes_{sg}" USING gin ("grebi:datasources");')
    # A source id may be any length: the InChI of a large molecule is one, and
    # ChEBI has them up to 4,000 characters. A GIN index stores every element
    # of the array as a key, and a key over a third of a page fails the build
    # ("index row size 2784 exceeds maximum 2712"), so the index holds the
    # first SOURCE_ID_KEY_CHARS characters of each id, which is what the cast
    # cuts them to. An id that short is its own key, as it always was. The API
    # asks for the key and for the whole id together
    # (GrebiPostgresClient.sourceIdsContain, sourceIdsOverlap), writing the
    # cast exactly as it is here, which is how the planner finds this index.
    stmts.append(f'CREATE INDEX "idx_nodes_{sg}_sourceIds_gin" ON "nodes_{sg}" '
                 f'USING gin (("grebi:sourceIds"::varchar({SOURCE_ID_KEY_CHARS})[]));')

    # Embedding indexes from column definitions
    with open(nodes_cols_file) as f:
        for line in f:
            line = line.strip()
            if line.startswith('"embedding:'):
                col_name = line.split('"')[1]  # extract name between first quotes
                safe_model = col_name.replace("embedding:", "").replace("-", "_").replace(".", "_")
                stmts.append(
                    f'CREATE INDEX "idx_nodes_{sg}_embedding_{safe_model}" ON "nodes_{sg}" '
                    f'USING hnsw ("{col_name}" vector_cosine_ops);'
                )

    # Blobs primary key
    stmts.append(f'ALTER TABLE "blobs_{sg}" ADD PRIMARY KEY (id);')

    # Autocomplete index
    stmts.append(f'CREATE INDEX "idx_autocomplete_{sg}_trgm" ON "autocomplete_{sg}" USING gin (label gin_trgm_ops);')

    # (The materialised query tables and their indexes are the other half of
    # the load: load_queries.)
    tables = [
        f'"edges_{sg}"',
        f'"nodes_{sg}"',
        f'"blobs_{sg}"',
        f'"autocomplete_{sg}"',
    ]
    run_index_statements(sg, stmts, tables, psql_base, parallel_workers, maintenance_work_mem)


def run_index_statements(
    sg: str,
    stmts: list[str],
    tables: list[str],
    psql_base: list[str] | None,
    parallel_workers: int,
    maintenance_work_mem: str,
):
    """Run index statements one by one, with the parallel and memory settings asked for."""
    print(f"  Creating {len(stmts)} indexes for {sg}...", flush=True)
    t0 = time.time()

    if parallel_workers > 0:
        print(f"  Setting parallel_workers={parallel_workers} on {len(tables)} tables for {sg}", flush=True)
        for table in tables:
            run_psql(f"ALTER TABLE {table} SET (parallel_workers = {parallel_workers});", f"parallel_workers_{table}", psql_base)

    set_prefix = ""
    if maintenance_work_mem:
        set_prefix += f"SET maintenance_work_mem = '{maintenance_work_mem}';\n"
        print(f"  Setting maintenance_work_mem={maintenance_work_mem} per index session", flush=True)
    if parallel_workers > 0:
        set_prefix += f"SET max_parallel_maintenance_workers = {parallel_workers};\n"
        print(f"  Setting max_parallel_maintenance_workers={parallel_workers} per index session", flush=True)

    try:
        for idx_i, stmt in enumerate(stmts, 1):
            short = stmt.split("(")[0].strip() if "(" in stmt else stmt.strip()
            print(f"    [{idx_i}/{len(stmts)}] {short} ...", flush=True)
            stmt_t0 = time.time()
            run_psql(set_prefix + stmt, f"index_{sg}_{idx_i}", psql_base)
            print(f"    [{idx_i}/{len(stmts)}] done ({time.time() - stmt_t0:.1f}s)", flush=True)
    finally:
        if parallel_workers > 0:
            for table in tables:
                run_psql(f"ALTER TABLE {table} RESET (parallel_workers);", f"reset_parallel_workers_{table}", psql_base)

    elapsed = time.time() - t0
    print(f"  Indexes for {sg} created in {elapsed:.1f}s", flush=True)


# A listing in name order is served by walking the name index and filtering
# each row, which finds a type's or datasource's members at once when they have
# names. Two thirds of the nodes have none, and when a group has (almost) no
# named member the walk passes every named node in the graph before reaching
# the nameless tail. Such a group, if it is large enough to be slow and small
# enough for an index to be worth it, gets a partial name index, which the
# planner takes for exactly the filter the API renders:
#   "grebi:type" @> ARRAY['<type>']::text[]
PARTIAL_NAME_INDEX_MIN_NODES = 100_000   # under this the API reads the matches whole
PARTIAL_NAME_INDEX_MAX_SHARE = 0.2       # above this the members are everywhere anyway
PARTIAL_NAME_INDEX_MAX_NAMED = 100       # this many named members and the walk finds them


def sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def table_exists(table: str, psql_base: list[str] | None = None) -> bool:
    return bool(psql_query(
        f"select 1 from pg_class where relkind = 'r' and pg_table_is_visible(oid) and relname = {sql_literal(table)}",
        psql_base))


def nameless_groups(sg: str, metadata: dict, psql_base: list[str] | None) -> list[tuple[str, str, int]]:
    """
    The (column, value, node count) of each type and datasource whose nodes
    are many and all but nameless, from the metadata's counts and a probe of
    the loaded table that stops at the first few named members.
    """
    total = float(psql_query(f"SELECT reltuples FROM pg_class WHERE relname = 'nodes_{sg}'", psql_base)[0])
    by_column = {
        "grebi:type": {t: int(v.get("count", 0)) for t, v in (metadata.get("types") or {}).items()},
        "grebi:datasources": {d: int(c) for d, c in (metadata.get("node_counts_by_datasource") or {}).items()},
    }
    groups = []
    for column, counts in by_column.items():
        for value, count in sorted(counts.items()):
            if not PARTIAL_NAME_INDEX_MIN_NODES <= count <= PARTIAL_NAME_INDEX_MAX_SHARE * total:
                continue
            named = psql_query(
                f'SELECT count(*) FROM (SELECT 1 FROM "nodes_{sg}" WHERE "{column}" @> ARRAY[{sql_literal(value)}]::text[]'
                f' AND "grebi:name" IS NOT NULL LIMIT {PARTIAL_NAME_INDEX_MAX_NAMED}) named',
                psql_base,
            )
            if int(named[0]) < PARTIAL_NAME_INDEX_MAX_NAMED:
                groups.append((column, value, count))
    return groups


def create_partial_name_indexes(
    sg: str,
    psql_base: list[str] | None = None,
    parallel_workers: int = 0,
    maintenance_work_mem: str = "",
):
    """A partial name index for each large, nameless type and datasource of the subgraph."""
    metadata_file = f"{sg}_metadata.json"
    if not os.path.exists(metadata_file):
        print(f"  No {metadata_file}: no partial name indexes for {sg}", flush=True)
        return
    with open(metadata_file) as f:
        metadata = json.load(f)
    groups = nameless_groups(sg, metadata, psql_base)
    print(f"  {len(groups)} nameless types/datasources get a partial name index for {sg}: "
          + ", ".join(f"{value} ({count})" for _, value, count in groups), flush=True)
    stmts = []
    for i, (column, value, count) in enumerate(groups, 1):
        kind = "type" if column == "grebi:type" else "datasource"
        name = f"idx_nodes_{sg}_name_{kind}{i}"
        stmts.append(f'CREATE INDEX "{name}" ON "nodes_{sg}" USING btree ("grebi:name")'
                     f' WHERE "{column}" @> ARRAY[{sql_literal(value)}]::text[];')
        stmts.append(f'COMMENT ON INDEX "{name}" IS {sql_literal(f"name order of the {count} nodes with {column} {value}, all nameless")};')
    if stmts:
        run_index_statements(sg, stmts, [f'"nodes_{sg}"'], psql_base, parallel_workers, maintenance_work_mem)


def report_gene_disease_sizing(sg: str, psql_base: list[str] | None = None):
    """Log how many gene-disease association edges survive the CTD exclusion."""
    sql = (
        f'SELECT count(*) FILTER (WHERE NOT (\'CTD\' = ANY("grebi:datasources"))) AS non_ctd, '
        f'count(*) AS total FROM "edges_{sg}" '
        f'WHERE "grebi:type" = \'biolink:gene_to_disease_association\';'
    )
    cmd = list(psql_base) if psql_base else ["psql", "-v", "ON_ERROR_STOP=1"]
    proc = subprocess.run(cmd + ["-t", "-A", "-c", sql], text=True, capture_output=True)
    if proc.returncode != 0:
        print(f"  sizing report skipped for {sg}: {proc.stderr.strip()}", flush=True)
        return
    non_ctd, total = (proc.stdout.strip().split("|") + ["?", "?"])[:2]
    print(f"  SIZING {sg}: biolink:gene_to_disease_association edges = {total}, "
          f"non-CTD = {non_ctd} (materialised disease_to_genes/gene_to_diseases rows)", flush=True)


# ---------------------------------------------------------------------------
# Main loading function
# ---------------------------------------------------------------------------

def load_base(
    psql_base: list[str] | None = None,
    drop_existing: bool = False,
    parallel_workers: int = 0,
    maintenance_work_mem: str = "",
):
    """
    Load the base of every subgraph found in the working directory, using
    COPY FREEZE: its edges, nodes, blobs and autocomplete tables, the graph
    metadata with the build it is of, and the prefix map. The query tables are
    loaded afterwards, by load_queries.

    Args:
        psql_base: Base psql command list (e.g. ["psql", "-h", sock, "-p", port, ...])
        drop_existing: If True, DROP tables before creating (for external postgres)
        parallel_workers: Per-table parallel_workers and max_parallel_maintenance_workers for index builds
        maintenance_work_mem: Session maintenance_work_mem to use for index builds
    """
    subgraphs = discover_subgraphs()
    print(f"Discovered subgraphs: {' '.join(subgraphs)}", flush=True)

    # Extensions
    print("=== Creating extensions ===", flush=True)
    run_psql(
        "CREATE EXTENSION IF NOT EXISTS vector;\n"
        "CREATE EXTENSION IF NOT EXISTS pg_trgm;",
        "extensions",
        psql_base,
    )

    # === Process each subgraph ===
    for sg in subgraphs:
        print(f"=== Processing subgraph: {sg} ===", flush=True)

        # --- Read column definitions ---
        edges_cols_files = sorted(glob.glob(f"postgres_edges_columns_{sg}_*.txt"))
        edges_cols_file = edges_cols_files[0]
        with open(edges_cols_file) as f:
            edges_cols = ",".join(line.strip() for line in f if line.strip())

        nodes_cols_files = sorted(glob.glob(f"postgres_nodes_columns_{sg}_*.txt"))
        nodes_cols_file = nodes_cols_files[0]
        with open(nodes_cols_file) as f:
            nodes_cols = ",".join(line.strip() for line in f if line.strip())

        # --- Collect pgbin files ---
        edges_pgbins = sorted(Path(p) for p in glob.glob(f"postgres_edges_{sg}_*.pgbin"))
        nodes_pgbins = sorted(Path(p) for p in glob.glob(f"postgres_nodes_{sg}_*.pgbin"))
        blobs_pgbins = sorted(Path(p) for p in glob.glob(f"postgres_blobs_{sg}_*.pgbin") if os.path.getsize(p) > 0)
        autocomplete_pgbins = sorted(Path(p) for p in glob.glob(f"autocomplete_{sg}_*.pgbin") if os.path.getsize(p) > 0)

        # --- DROP THE QUERY TABLES OF THE BUILD BEING REPLACED ---
        # An external database is refreshed in place. Its query tables name
        # nodes by the ids of the build they were run on, so none of them
        # outlives that build's base tables: they are dropped here, with their
        # rows of graph_queries, and load_queries brings this build's.
        if drop_existing:
            stale = list_query_tables(sg, psql_base, known_graphs=subgraphs)
            if stale:
                print(f"  dropping {len(stale)} query table(s) of the build being replaced: {' '.join(stale)}", flush=True)
                run_psql("\n".join(f'DROP TABLE IF EXISTS "{t}" CASCADE;' for t in stale),
                         f"drop_query_tables_{sg}", psql_base)
            if table_exists("graph_queries", psql_base):
                run_psql(f"DELETE FROM graph_queries WHERE graph = {sql_literal(sg)};", f"forget_queries_{sg}", psql_base)
            run_psql("DROP TABLE IF EXISTS graph_queries_directory;", "", psql_base)

        # --- EDGES TABLE ---
        create_edges = f'CREATE TABLE "edges_{sg}" ({edges_cols}) WITH (fillfactor=100);'
        load_table(f"edges_{sg}", create_edges, edges_pgbins, psql_base, drop_existing=drop_existing)

        # --- NODES TABLE ---
        # SET STORAGE EXTERNAL on embedding vectors to prevent TOAST compression
        nodes_storage_stmts = ""
        with open(nodes_cols_file) as f:
            for line in f:
                line = line.strip()
                if line.startswith('"embedding:'):
                    col_name = line.split('"')[1]
                    nodes_storage_stmts += f'\nALTER TABLE "nodes_{sg}" ALTER COLUMN "{col_name}" SET STORAGE EXTERNAL;'
        create_nodes = f'CREATE TABLE "nodes_{sg}" ({nodes_cols}) WITH (fillfactor=100);' + \
            nodes_storage_stmts
        load_table(f"nodes_{sg}", create_nodes, nodes_pgbins, psql_base, drop_existing=drop_existing)

        # --- BLOBS TABLE ---
        # SET STORAGE EXTERNAL on json column: data is already zlib-compressed
        create_blobs = f'CREATE TABLE "blobs_{sg}" (id bytea NOT NULL, json bytea NOT NULL);' + \
            f'\nALTER TABLE "blobs_{sg}" ALTER COLUMN json SET STORAGE EXTERNAL;'
        load_table(f"blobs_{sg}", create_blobs, blobs_pgbins, psql_base, drop_existing=drop_existing)

        # --- AUTOCOMPLETE TABLE ---
        create_autocomplete = f'CREATE TABLE "autocomplete_{sg}" (label TEXT NOT NULL) WITH (fillfactor=100);'
        load_table(f"autocomplete_{sg}", create_autocomplete, autocomplete_pgbins, psql_base,
                   drop_existing=drop_existing)

        # --- INDEXES ---
        create_indexes_for_subgraph(
            sg,
            nodes_cols_file,
            psql_base,
            parallel_workers=parallel_workers,
            maintenance_work_mem=maintenance_work_mem,
        )

        # --- ANALYZE ---
        analyze_stmts = "\n".join([
            f'ANALYZE "edges_{sg}";',
            f'ANALYZE "nodes_{sg}";',
            f'ANALYZE "blobs_{sg}";',
            f'ANALYZE "autocomplete_{sg}";',
        ])
        run_psql(analyze_stmts, f"analyze_{sg}", psql_base)

        # --- PARTIAL NAME INDEXES for the big nameless types and datasources ---
        create_partial_name_indexes(
            sg,
            psql_base,
            parallel_workers=parallel_workers,
            maintenance_work_mem=maintenance_work_mem,
        )

        # --- SIZING REPORT (local build only; too heavy for a shared server) ---
        # disease_to_genes / gene_to_diseases are still served live because their
        # base — every gene_to_disease_association edge — would be ~130M rows
        # materialised. Both templates exclude CTD, so the number that decides
        # whether they can be materialised in full is the non-CTD count.
        if not drop_existing:
            report_gene_disease_sizing(sg, psql_base)

    # --- GRAPH METADATA TABLE ---
    print("=== Loading graph metadata ===", flush=True)
    drop_meta = 'DROP TABLE IF EXISTS graph_metadata CASCADE;\n' if drop_existing else ""
    # JSON, not JSONB: a jsonb value is capped at 256 MB and a subgraph's
    # metadata (mostly the edges summary) has outgrown that. The API only ever
    # reads the whole document and parses it itself, so nothing needs jsonb.
    # The build a graph is of sits beside its metadata, in columns of its own:
    # the loader and the API compare it without reading a document of hundreds
    # of megabytes, and it can be set on a database loaded before builds had an
    # identity (stamp) without rewriting one.
    create_meta = (
        f"{drop_meta}"
        "CREATE TABLE graph_metadata (graph TEXT PRIMARY KEY, metadata JSON NOT NULL,"
        " build_id TEXT, build_name TEXT, build_session TEXT, build_created TEXT);"
    )

    metadata_files = sorted(glob.glob("*_metadata.json"))
    if metadata_files:
        # Write TSV for COPY
        with open("graph_metadata.tsv", "w") as f:
            import csv
            w = csv.writer(f, delimiter="\t")
            for mf in metadata_files:
                sg = mf.removesuffix("_metadata.json")
                with open(mf) as fi:
                    metadata = json.load(fi)
                build = metadata.get("build") or {}
                w.writerow([sg, json.dumps(metadata, separators=(",", ":")), build.get("id") or "",
                            build.get("name") or "", build.get("session_id") or "", build.get("created") or ""])
                print(f"  {sg}: build {build.get('name') or '(none)'} {build.get('id') or ''}", flush=True)

        abs_tsv = str(Path("graph_metadata.tsv").resolve())
        run_psql(
            f"{create_meta}\n"
            f"\\copy graph_metadata FROM '{abs_tsv}' WITH (FORMAT csv, DELIMITER E'\\t')",
            "graph_metadata",
            psql_base,
        )
    else:
        run_psql(create_meta, "graph_metadata", psql_base)

    run_psql("ANALYZE graph_metadata;", "analyze_metadata", psql_base)

    # --- GRAPH QUERIES TABLE ---
    # Empty until load_queries; it is here from the first so that the API finds
    # a database whose queries are in rows, not in the metadata document.
    run_psql(GRAPH_QUERIES_DDL, "graph_queries", psql_base)

    # --- PREFIX MAP TABLE ---
    # The runtime prefix-normalisation helper (grebi_reprefix, spawned by the
    # Java backend) reads its prefix map from this table instead of an NFS file.
    # Stored as a single BYTEA blob holding the whole prefix_map_normalise.json,
    # mirroring how OLS stores its PCA models in postgres.
    print("=== Loading prefix map ===", flush=True)
    prefix_map_path = os.environ.get(
        "GREBI_PREFIX_MAP_PATH",
        "/opt/grebi_dataload/prefix_maps/prefix_map_normalise.json",
    )
    prefix_map_hex = Path(prefix_map_path).read_bytes().hex()
    drop_prefix_map = 'DROP TABLE IF EXISTS grebi_prefix_map CASCADE;\n' if drop_existing else ""
    run_psql(
        f"{drop_prefix_map}"
        "CREATE TABLE grebi_prefix_map (name TEXT PRIMARY KEY, data BYTEA NOT NULL);\n"
        "DELETE FROM grebi_prefix_map WHERE name = 'prefix_map_normalise';\n"
        f"INSERT INTO grebi_prefix_map (name, data) VALUES ('prefix_map_normalise', '\\x{prefix_map_hex}');",
        "grebi_prefix_map",
        psql_base,
    )

    print("=== Base loaded ===", flush=True)


# ---------------------------------------------------------------------------
# The queries half
# ---------------------------------------------------------------------------

# One row per materialised query of a graph: what the API serves the query's
# table from. `entry` is the query's metadata as the runner wrote it (its
# storage table, typed columns and serving directives among it); the API reads
# the rest of the row only to tell that a table changed.
GRAPH_QUERIES_DDL = """
CREATE TABLE IF NOT EXISTS graph_queries (
    graph TEXT NOT NULL,
    query_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    table_name TEXT NOT NULL,
    query_hash TEXT NOT NULL,
    build_id TEXT NOT NULL,
    num_rows BIGINT,
    entry JSON NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (graph, query_id)
);
"""

# What a directory of query tables held when it was last loaded whole
# (queries --if-changed). A stack loads its queries/ when it first starts and
# again when the directory has been replaced by a newer one; otherwise it
# leaves the database as it is, which an update of the queries may have
# changed since.
QUERIES_DIRECTORY_DDL = """
CREATE TABLE IF NOT EXISTS graph_queries_directory (
    one_row BOOLEAN PRIMARY KEY DEFAULT true CHECK (one_row),
    fingerprint TEXT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""

# The hash of a query table that was loaded before queries had one (stamp).
LEGACY_HASH = "legacy"

INDEX_STATEMENT = re.compile(r'^CREATE INDEX "([^"]+)" ON "([^"]+)" (.*)$')


class LoadError(RuntimeError):
    """A load that was refused or failed, said in a way an operator can act on."""


def discover_query_tables(directory: str = ".") -> list[dict]:
    """The query tables in a directory: each a metadata file <table>.json beside
    its <table>.pgbin, .columns and .indexes, all named after the table (the
    name was computed once at materialise time, incl. the 63-char rule)."""
    found = []
    for meta_file in sorted(glob.glob(os.path.join(directory, "matq_*.json"))):
        with open(meta_file) as f:
            entry = json.load(f)
        table = entry.get("table")
        if os.path.basename(meta_file) != f"{table}.json":
            raise LoadError(f"{meta_file} describes table {table}: a query table's files are named after it")
        for key in ("id", "subgraph", "query_hash"):
            if not entry.get(key):
                raise LoadError(f"{meta_file} has no {key}: it was not written by this version of the runner")
        if not (entry.get("build") or {}).get("id"):
            raise LoadError(f"{meta_file} does not say which build its rows are of")
        base = os.path.join(directory, table)
        for suffix in (".pgbin", ".columns", ".indexes"):
            if not os.path.exists(base + suffix):
                raise LoadError(f"{base}{suffix} is missing")
        found.append({"entry": entry, "table": table, "graph": entry["subgraph"], "base": base})
    return found


def directory_fingerprint(found: list[dict]) -> str:
    """What says a directory of query tables is the one loaded before: its
    tables and their hashes."""
    lines = sorted(f"{t['table']}\t{t['entry']['query_hash']}" for t in found)
    return hashlib.sha256("\n".join(lines).encode()).hexdigest()


def graph_builds(psql_base: list[str] | None = None) -> dict[str, str | None]:
    """{graph: build id} of the graphs a database holds; None for a graph
    loaded before builds had an identity."""
    if not table_exists("graph_metadata", psql_base):
        return {}
    has_build = psql_query(
        "select 1 from information_schema.columns where table_name = 'graph_metadata' and column_name = 'build_id'",
        psql_base)
    rows = psql_query(
        "select graph || E'\\t' || coalesce(build_id, '') from graph_metadata" if has_build
        else "select graph || E'\\t' from graph_metadata", psql_base)
    builds = {}
    for row in rows:
        graph, _, build = row.partition("\t")
        builds[graph] = build or None
    return builds


def loaded_queries(graph: str, psql_base: list[str] | None = None) -> dict[str, dict]:
    """{query_id: {query_hash, table_name, build_id}} of a graph's rows of graph_queries."""
    if not table_exists("graph_queries", psql_base):
        return {}
    rows = psql_query(
        "select query_id || E'\\t' || query_hash || E'\\t' || table_name || E'\\t' || build_id"
        f" from graph_queries where graph = {sql_literal(graph)}", psql_base)
    out = {}
    for row in rows:
        query_id, query_hash, table_name, build = row.split("\t")
        out[query_id] = {"query_hash": query_hash, "table_name": table_name, "build_id": build}
    return out


class GraphLock:
    """
    A per-graph advisory lock, held by a psql session of its own for as long
    as a load of the graph's queries runs, so that two loads cannot swap
    tables under each other. It goes with the session: a loader that dies
    leaves nothing locked.
    """

    def __init__(self, graph: str, psql_base: list[str] | None = None, wait: bool = False):
        self.graph = graph
        self.psql_base = list(psql_base) if psql_base else ["psql", "-v", "ON_ERROR_STOP=1"]
        self.wait = wait
        self.session = None

    def __enter__(self):
        key = f"hashtext({sql_literal('grebi:queries:' + self.graph)})"
        self.session = subprocess.Popen(self.psql_base + ["-At"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                        stderr=subprocess.PIPE, text=True)
        if self.wait:
            print(f"  waiting for the queries lock of {self.graph}...", flush=True)
            self.session.stdin.write(f"select pg_advisory_lock({key}) is not null;\n")
        else:
            self.session.stdin.write(f"select pg_try_advisory_lock({key});\n")
        self.session.stdin.flush()
        got = self.session.stdout.readline().strip()
        if got != "t":
            error = "" if got else self.session.stderr.read().strip()
            self.__exit__(None, None, None)
            raise LoadError(error or f"another load of the queries of {self.graph} is running; "
                                     f"wait for it, or pass --wait-for-lock")
        return self

    def __exit__(self, *exc):
        if self.session:
            try:
                self.session.stdin.close()
                self.session.wait(timeout=30)
            except Exception:  # noqa: BLE001
                self.session.kill()
            for stream in (self.session.stdout, self.session.stderr):
                stream.close()
            self.session = None


TEMPORARY_PREFIX = "matqtmp_"


def temporary_prefix(graph: str) -> str:
    """What the temporary names of a graph's query tables begin with. No query
    table is named so (they are matq_{graph}_{query}), and it says the graph,
    so that a load of the graph, which holds the graph's lock, can drop what
    an interrupted load of it left."""
    return TEMPORARY_PREFIX + hashlib.sha1(graph.encode()).hexdigest()[:8] + "_"


def temporary_name(table: str, graph: str) -> str:
    """The name a query table is built under before it takes its place: short
    enough whatever the table is called, and the same each time."""
    return temporary_prefix(graph) + hashlib.sha1(table.encode()).hexdigest()[:16]


def drop_temporary_tables(graph: str, psql_base: list[str] | None = None) -> None:
    """Drop what interrupted loads of a graph's queries left. Only under the graph's lock."""
    prefix = temporary_prefix(graph)
    left = [t for t in psql_query(
        "select relname from pg_class where relkind = 'r' and pg_table_is_visible(oid)"
        f" and left(relname, {len(prefix)}) = {sql_literal(prefix)}", psql_base)]
    if left:
        print(f"  dropping {len(left)} table(s) an interrupted load left: {' '.join(left)}", flush=True)
        run_psql("\n".join(f'DROP TABLE IF EXISTS "{t}" CASCADE;' for t in left), "", psql_base)


def load_query_table(
    found: dict,
    psql_base: list[str] | None = None,
    parallel_workers: int = 0,
    maintenance_work_mem: str = "",
) -> None:
    """Build one query table under a temporary name and swap it into place.

    The table it replaces is served until the swap commits: the drop of the
    old table, the rename of the new one and of its indexes, and the query's
    row of graph_queries are one transaction.
    """
    entry, table, graph, base = found["entry"], found["table"], found["graph"], found["base"]
    temporary = temporary_name(table, graph)
    print(f"  {table}: building as {temporary} ({entry['query_hash']})", flush=True)

    with open(base + ".columns") as f:
        columns = ",".join(line.strip() for line in f if line.strip())
    # A header-only pgbin (a query that legitimately materialised 0 rows)
    # still creates its (empty) table, so serving stays metadata-driven.
    run_psql(f'DROP TABLE IF EXISTS "{temporary}" CASCADE;', "", psql_base)
    load_table(temporary, f'CREATE TABLE "{temporary}" ({columns}) WITH (fillfactor=100);',
               [Path(base + ".pgbin")], psql_base)

    # Its indexes (a btree on row_number and one on each closure filter
    # column), from the .indexes sidecar, under temporary names too: the names
    # they will have belong to the indexes of the table being replaced.
    renames, statements = [], []
    with open(base + ".indexes") as f:
        for i, line in enumerate(line.strip() for line in f if line.strip()):
            m = INDEX_STATEMENT.match(line)
            if not m or m.group(2) != table:
                raise LoadError(f"{base}.indexes: not an index of {table}: {line}")
            statements.append(f'CREATE INDEX "{temporary}_i{i}" ON "{temporary}" {m.group(3)}')
            renames.append(f'ALTER INDEX "{temporary}_i{i}" RENAME TO "{m.group(1)}";')
    run_index_statements(table, statements, [f'"{temporary}"'], psql_base, parallel_workers, maintenance_work_mem)
    run_psql(f'ANALYZE "{temporary}";', "", psql_base)

    entry_json = json.dumps(entry, separators=(",", ":"))
    quote = "$grebi_entry$"
    if quote in entry_json:
        raise LoadError(f"the metadata of {table} cannot be quoted")
    num_rows = entry.get("num_results")
    swap = "\n".join([
        "BEGIN;",
        f'DROP TABLE IF EXISTS "{table}" CASCADE;',
        f'ALTER TABLE "{temporary}" RENAME TO "{table}";',
        *renames,
        "INSERT INTO graph_queries (graph, query_id, kind, table_name, query_hash, build_id, num_rows, entry, loaded_at)"
        f" VALUES ({sql_literal(graph)}, {sql_literal(entry['id'])}, {sql_literal(entry.get('kind') or 'standalone')},"
        f" {sql_literal(table)}, {sql_literal(entry['query_hash'])}, {sql_literal(entry['build']['id'])},"
        f" {int(num_rows) if num_rows is not None else 'NULL'}, {quote}{entry_json}{quote}::json, now())"
        " ON CONFLICT (graph, query_id) DO UPDATE SET kind = EXCLUDED.kind, table_name = EXCLUDED.table_name,"
        " query_hash = EXCLUDED.query_hash, build_id = EXCLUDED.build_id, num_rows = EXCLUDED.num_rows,"
        " entry = EXCLUDED.entry, loaded_at = EXCLUDED.loaded_at;",
        "COMMIT;",
    ])
    run_psql(swap, f"swap_{table}", psql_base)


def remove_queries(graph: str, query_ids: list[str], psql_base: list[str] | None = None) -> None:
    """Drop the tables of queries that are gone, with their rows of graph_queries."""
    loaded = loaded_queries(graph, psql_base)
    for query_id in query_ids:
        if query_id not in loaded:
            print(f"  {graph}: {query_id} is not loaded, nothing to remove", flush=True)
            continue
        table = loaded[query_id]["table_name"]
        run_psql(
            "BEGIN;\n"
            f'DROP TABLE IF EXISTS "{table}" CASCADE;\n'
            f"DELETE FROM graph_queries WHERE graph = {sql_literal(graph)} AND query_id = {sql_literal(query_id)};\n"
            "COMMIT;", f"remove_{table}", psql_base)


def load_queries(
    directory: str = ".",
    psql_base: list[str] | None = None,
    prune: bool = False,
    remove: dict[str, list[str]] | None = None,
    force: bool = False,
    wait_for_lock: bool = False,
    parallel_workers: int = 0,
    maintenance_work_mem: str = "",
    if_changed: bool = False,
    prune_graphs: list[str] | None = None,
) -> dict:
    """
    Load the query tables found in a directory, and drop those asked to go.

    A table whose hash the database already holds is left alone, so loading
    the same tables again does nothing. Nothing is touched unless every table
    is of the build of its graph in this database.

    Args:
        prune: also drop every query table of the graphs loaded that is not
               among the tables given (a dataload brings them all)
        prune_graphs: the graphs to prune, when they are not just those with a
               table among the ones given: a graph whose last query is gone has
               none, and is pruned only if it is named
        remove: {graph: [query ids]} to drop
        force: load a table even if its hash is already loaded
        if_changed: do nothing when the directory holds what it held the last
               time it was loaded with this option, whatever the database has
               been given since (see QUERIES_DIRECTORY_DDL)

    Returns {"loaded": [...], "unchanged": [...], "removed": [...]} of "graph:query".
    """
    found = discover_query_tables(directory)
    remove = remove or {}
    graphs = sorted({t["graph"] for t in found} | set(remove) | set(prune_graphs or [] if prune else []))
    if not graphs:
        print("No query tables to load.", flush=True)
        return {"loaded": [], "unchanged": [], "removed": []}

    # --- every table is of its graph's build, or nothing is loaded ---
    builds = graph_builds(psql_base)
    for graph in graphs:
        if graph not in builds:
            raise LoadError(f"the database has no graph {graph}: its base is loaded first (load_postgres.py base)")
        if not builds[graph]:
            raise LoadError(
                f"the database does not say which build its graph {graph} is of (it was loaded before builds "
                f"had an identity), so it cannot take query tables; stamp it first (load_postgres.py stamp)")
    for t in found:
        build = t["entry"]["build"]
        if build["id"] != builds[t["graph"]]:
            raise LoadError(
                f"{t['table']} is of build {build.get('name')} ({build['id']}) and the database's "
                f"{t['graph']} is of build {builds[t['graph']]}: query tables name nodes by the ids of the "
                f"build they were run on, and are refused by a database of another")

    fingerprint = directory_fingerprint(found) if if_changed else None
    if (fingerprint and table_exists("graph_queries_directory", psql_base)
            and psql_query("select fingerprint from graph_queries_directory", psql_base) == [fingerprint]):
        print(f"The {len(found)} query tables of {directory} were loaded before and the directory "
              f"has not changed since: nothing to do.", flush=True)
        return {"loaded": [], "unchanged": [f"{t['graph']}:{t['entry']['id']}" for t in found], "removed": []}

    run_psql(GRAPH_QUERIES_DDL, "", psql_base)
    result = {"loaded": [], "unchanged": [], "removed": []}
    for graph in graphs:
        print(f"=== Queries of {graph} ===", flush=True)
        with GraphLock(graph, psql_base, wait=wait_for_lock):
            drop_temporary_tables(graph, psql_base)
            loaded = loaded_queries(graph, psql_base)
            tables = [t for t in found if t["graph"] == graph]
            for t in tables:
                query_id = t["entry"]["id"]
                have = loaded.get(query_id)
                if (have and not force and have["query_hash"] == t["entry"]["query_hash"]
                        and have["table_name"] == t["table"] and table_exists(t["table"], psql_base)):
                    print(f"  {t['table']}: already loaded ({have['query_hash']})", flush=True)
                    result["unchanged"].append(f"{graph}:{query_id}")
                    continue
                load_query_table(t, psql_base, parallel_workers, maintenance_work_mem)
                result["loaded"].append(f"{graph}:{query_id}")

            gone = list(remove.get(graph, []))
            if prune:
                keep = {t["entry"]["id"] for t in tables}
                gone += [q for q in loaded if q not in keep and q not in gone]
            if gone:
                print(f"  removing {len(gone)} query table(s): {' '.join(gone)}", flush=True)
                remove_queries(graph, gone, psql_base)
                result["removed"] += [f"{graph}:{q}" for q in gone]
            if prune:
                # tables no row accounts for, from before queries had rows
                keep_tables = {t["table"] for t in tables}
                strays = [t for t in list_query_tables(graph, psql_base) if t not in keep_tables]
                if strays:
                    print(f"  dropping {len(strays)} stray table(s): {' '.join(strays)}", flush=True)
                    run_psql("\n".join(f'DROP TABLE IF EXISTS "{t}" CASCADE;' for t in strays), "", psql_base)
    if fingerprint:
        run_psql(QUERIES_DIRECTORY_DDL
                 + f"INSERT INTO graph_queries_directory (fingerprint) VALUES ({sql_literal(fingerprint)})"
                   " ON CONFLICT (one_row) DO UPDATE SET fingerprint = EXCLUDED.fingerprint, loaded_at = now();",
                 "", psql_base)
    print(f"=== Queries loaded: {len(result['loaded'])} loaded, {len(result['unchanged'])} unchanged, "
          f"{len(result['removed'])} removed ===", flush=True)
    return result


# ---------------------------------------------------------------------------
# Stamping a database loaded before builds had an identity
# ---------------------------------------------------------------------------

def stamp(graph: str, build: dict, hashes: dict[str, str] | None = None, psql_base: list[str] | None = None) -> None:
    """
    Give a graph loaded before builds had an identity a build, so that it can
    take query tables run on the Neo4j store of the same dataload (which is
    stamped with the same build, see scripts/stamp_build.py).

    Its query entries move from the lists in its metadata document to rows of
    graph_queries, which is where a load of queries looks. `hashes` gives the
    hash of each query ({query_id: hash}, computed from the templates the
    tables were built from); a query without one is recorded as legacy, and an
    update will run it again.
    """
    hashes = hashes or {}
    if graph not in graph_builds(psql_base):
        raise LoadError(f"the database has no graph {graph}")
    run_psql(
        "ALTER TABLE graph_metadata ADD COLUMN IF NOT EXISTS build_id TEXT;\n"
        "ALTER TABLE graph_metadata ADD COLUMN IF NOT EXISTS build_name TEXT;\n"
        "ALTER TABLE graph_metadata ADD COLUMN IF NOT EXISTS build_session TEXT;\n"
        "ALTER TABLE graph_metadata ADD COLUMN IF NOT EXISTS build_created TEXT;\n"
        + GRAPH_QUERIES_DDL, "", psql_base)
    have = graph_builds(psql_base)[graph]
    if have and have != build["id"]:
        raise LoadError(f"{graph} is already of build {have}")

    # The entries, out of the metadata document. Read through psql as text:
    # the document may be far larger than a jsonb value can be.
    rows = psql_query(
        "select coalesce((metadata->'materialised_templates')::text, '[]') || E'\\t' ||"
        " coalesce((metadata->'materialised_queries')::text, '[]')"
        f" from graph_metadata where graph = {sql_literal(graph)}", psql_base)
    templates_json, _, queries_json = rows[0].partition("\t")
    entries = [dict(e, kind="parameterised") for e in json.loads(templates_json)]
    entries += [dict(e, kind="standalone") for e in json.loads(queries_json)]

    statements = ["BEGIN;",
                  f"UPDATE graph_metadata SET build_id = {sql_literal(build['id'])},"
                  f" build_name = {sql_literal(build.get('name') or '')},"
                  f" build_session = {sql_literal(build.get('session_id') or '')},"
                  f" build_created = {sql_literal(build.get('created') or '')} WHERE graph = {sql_literal(graph)};"]
    quote = "$grebi_entry$"
    existing = loaded_queries(graph, psql_base)
    moved = 0
    for entry in entries:
        if not entry.get("id") or not entry.get("table") or entry["id"] in existing:
            continue
        query_hash = hashes.get(entry["id"], LEGACY_HASH)
        entry = dict(entry, subgraph=graph, query_hash=query_hash,
                     build={"id": build["id"], "name": build.get("name")})
        entry_json = json.dumps(entry, separators=(",", ":"))
        if quote in entry_json:
            raise LoadError(f"the metadata of {entry['id']} cannot be quoted")
        num_rows = entry.get("num_results")
        statements.append(
            "INSERT INTO graph_queries (graph, query_id, kind, table_name, query_hash, build_id, num_rows, entry)"
            f" VALUES ({sql_literal(graph)}, {sql_literal(entry['id'])}, {sql_literal(entry['kind'])},"
            f" {sql_literal(entry['table'])}, {sql_literal(query_hash)}, {sql_literal(build['id'])},"
            f" {int(num_rows) if num_rows is not None else 'NULL'}, {quote}{entry_json}{quote}::json);")
        moved += 1
    statements.append("COMMIT;")
    run_psql("\n".join(statements), f"stamp_{graph}", psql_base)
    print(f"  {graph}: build {build.get('name')} ({build['id']}), {moved} query entries moved to graph_queries, "
          f"{sum(1 for e in entries if e.get('id') in hashes)} with a hash", flush=True)


# ---------------------------------------------------------------------------
# Command line
# ---------------------------------------------------------------------------

def main(argv=None):
    import argparse
    parser = argparse.ArgumentParser(description="Load grebi data into PostgreSQL using COPY FREEZE")
    commands = parser.add_subparsers(dest="command", required=True)

    def index_options(p):
        p.add_argument("--parallel-workers", type=int, default=0,
                       help="Per-table parallel_workers and max_parallel_maintenance_workers for index builds")
        p.add_argument("--maintenance-work-mem", default="",
                       help="Session maintenance_work_mem for index builds")

    base = commands.add_parser("base", help="load the base tables, the graph metadata and the prefix map")
    base.add_argument("--local", action="store_true",
                      help="Local mode: tables are freshly created (no DROP)")
    index_options(base)

    queries = commands.add_parser("queries", help="load query tables, each swapped into place")
    queries.add_argument("--dir", default=".", help="where the tables' files are (default: here)")
    queries.add_argument("--prune", action="store_true",
                         help="drop the query tables of the graphs loaded that are not among those given")
    queries.add_argument("--graphs", default="",
                         help="with --prune: the graphs to prune (comma-separated), whether or not a table of "
                              "theirs is among those given")
    queries.add_argument("--remove", action="append", default=[], metavar="GRAPH:QUERY",
                         help="a query to drop; repeatable")
    queries.add_argument("--force", action="store_true", help="load a table even if its hash is already loaded")
    queries.add_argument("--wait-for-lock", action="store_true",
                         help="wait for another load of the same graph's queries instead of failing")
    queries.add_argument("--if-changed", action="store_true",
                         help="do nothing when the directory holds what it held the last time it was loaded "
                              "with this option (a stack's queries/, loaded when it starts)")
    index_options(queries)

    stamp_cmd = commands.add_parser("stamp", help="give a graph loaded before builds had an identity a build")
    stamp_cmd.add_argument("--graph", required=True)
    stamp_cmd.add_argument("--build", required=True, help="a build.json or BUILD file")
    stamp_cmd.add_argument("--hashes", help="a JSON file of {query_id: query_hash} for the tables the graph has")

    args = parser.parse_args(argv)
    try:
        if args.command == "base":
            load_base(drop_existing=not args.local, parallel_workers=args.parallel_workers,
                      maintenance_work_mem=args.maintenance_work_mem)
        elif args.command == "queries":
            remove: dict[str, list[str]] = {}
            for item in args.remove:
                graph, _, query_id = item.partition(":")
                if not graph or not query_id:
                    parser.error(f"--remove takes GRAPH:QUERY, not {item}")
                remove.setdefault(graph, []).append(query_id)
            load_queries(args.dir, prune=args.prune, remove=remove, force=args.force,
                         wait_for_lock=args.wait_for_lock, parallel_workers=args.parallel_workers,
                         maintenance_work_mem=args.maintenance_work_mem, if_changed=args.if_changed,
                         prune_graphs=[g for g in args.graphs.split(",") if g])
        elif args.command == "stamp":
            with open(args.build) as f:
                build = json.load(f)
            if not build.get("id"):
                parser.error(f"{args.build} is not a build: it has no id")
            hashes = None
            if args.hashes:
                with open(args.hashes) as f:
                    hashes = json.load(f)
            stamp(args.graph, build, hashes)
    except LoadError as e:
        sys.exit(f"ERROR: {e}")


if __name__ == "__main__":
    main()

