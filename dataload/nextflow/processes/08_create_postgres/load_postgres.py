#!/usr/bin/env python3
"""
Core PostgreSQL loading logic shared by both local (create_postgres.nf) and
external (populate_external_postgres) paths.

Uses COPY ... WITH (FORMAT binary, FREEZE) by wrapping CREATE TABLE and all
COPY commands for each table in a single transaction.  FREEZE marks rows as
already frozen, skipping future VACUUM passes.

The actual COPY is done by piping psql scripts to `psql` subprocesses (no
Python DB driver needed).
"""
from __future__ import annotations

import glob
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


def discover_matq_tables(sg: str) -> list[str]:
    """The subgraph's materialised query tables, one per matq_{sg}_*.pgbin.

    The pgbin (and its .columns/.indexes sidecars) are named after the table —
    the name was computed once at materialise time (incl. the 63-char
    truncate+hash rule), so it is never re-derived here.
    """
    return sorted(
        os.path.basename(f).removesuffix(".pgbin")
        for f in glob.glob(f"matq_{sg}_*.pgbin")
    )


def list_query_tables(sg: str, psql_base: list[str] | None = None) -> list[str]:
    """Query tables that already exist in the database for this subgraph.

    Includes the pre-typed-table `materialised_queries_{sg}` so an upgrade from
    that layout reclaims its space. Matching is done in Python because LIKE
    treats the `_` in subgraph names as a wildcard.
    """
    existing = psql_query(
        "select relname from pg_class "
        "where relkind = 'r' and pg_table_is_visible(oid) "
        "and (relname like 'matq!_%' escape '!' "
        "or relname like 'materialised!_queries!_%' escape '!')",
        psql_base,
    )
    return [t for t in existing
            if t.startswith(f"matq_{sg}_") or t == f"materialised_queries_{sg}"]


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
    """Create all indexes for a subgraph (edges, nodes, blobs, autocomplete, mat_queries)."""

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

    # Materialised query tables: one typed table per query, each shipping its
    # own CREATE INDEX statements in a .indexes sidecar (GIN on the closure
    # filter columns + btree on row_number).
    matq_tables = discover_matq_tables(sg)
    for table in matq_tables:
        with open(f"{table}.indexes") as f:
            stmts.extend(line.strip() for line in f if line.strip())

    tables = [
        f'"edges_{sg}"',
        f'"nodes_{sg}"',
        f'"blobs_{sg}"',
        f'"autocomplete_{sg}"',
    ] + [f'"{table}"' for table in matq_tables]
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

def load_all(
    psql_base: list[str] | None = None,
    drop_existing: bool = False,
    parallel_workers: int = 0,
    maintenance_work_mem: str = "",
):
    """
    Load all data into PostgreSQL using COPY FREEZE.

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

        # --- DROP ORPHANED QUERY TABLES ---
        # An external database is refreshed in place, so a matq_ table whose query
        # was renamed or removed is never dropped by the per-table DROP below and
        # sits there forever (as materialised_queries_{sg} did after the typed-table
        # switch: 11GB of dead rows on a 5TB server).
        if drop_existing:
            keep = set(discover_matq_tables(sg))
            orphans = [t for t in list_query_tables(sg, psql_base) if t not in keep]
            if orphans:
                print(f"  dropping {len(orphans)} orphaned query table(s): {' '.join(orphans)}", flush=True)
                run_psql("\n".join(f'DROP TABLE IF EXISTS "{t}" CASCADE;' for t in orphans),
                         f"drop_orphans_{sg}", psql_base)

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

        # --- MATERIALISED QUERY TABLES (one typed table per query) ---
        # A header-only pgbin (a query that legitimately materialised 0 rows)
        # still creates its (empty) table, so serving stays metadata-driven.
        for table in discover_matq_tables(sg):
            with open(f"{table}.columns") as f:
                matq_cols = ",".join(line.strip() for line in f if line.strip())
            create_matq = f'CREATE TABLE "{table}" ({matq_cols}) WITH (fillfactor=100);'
            load_table(table, create_matq, [Path(f"{table}.pgbin")], psql_base,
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
        ] + [f'ANALYZE "{table}";' for table in discover_matq_tables(sg)])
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
    create_meta = (
        f"{drop_meta}"
        "CREATE TABLE graph_metadata (graph TEXT PRIMARY KEY, metadata JSON NOT NULL);"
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
                    w.writerow([sg, json.dumps(json.load(fi), separators=(",", ":"))])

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

    print("=== All data loaded ===", flush=True)


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Load grebi data into PostgreSQL using COPY FREEZE")
    parser.add_argument("--local", action="store_true",
                        help="Local mode: tables are freshly created (no DROP)")
    parser.add_argument("--parallel-workers", type=int, default=0,
                        help="Per-table parallel_workers and max_parallel_maintenance_workers for index builds")
    parser.add_argument("--maintenance-work-mem", default="",
                        help="Session maintenance_work_mem for index builds")
    args = parser.parse_args()

    load_all(
        drop_existing=not args.local,
        parallel_workers=args.parallel_workers,
        maintenance_work_mem=args.maintenance_work_mem,
    )
