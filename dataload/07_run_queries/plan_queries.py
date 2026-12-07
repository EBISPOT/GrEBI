#!/usr/bin/env python3
"""
What an update of the queries of a database would do: for each graph, which
materialised queries are new (no table yet), changed (a table of another
hash), unchanged, and removed (a table whose template is gone), found by
comparing the templates as they now are with the rows of graph_queries.

    plan_queries.py --templates DIR --subgraphs g1,g2 [--only id,id] [--out DIR]
                    [--neo-stores DIR [--neo-archives DIR]] [--stack-queries DIR] [-o plan.json]

The database is the one the PG* environment variables point at. Nothing is
changed: this is the dry run, and what the update then does is this plan.

A graph must say which build it is of (a database loaded before builds had an
identity is stamped first). An update works in the out/ directory of that
build: the files linking reads, the query tables and the results store there
are of one build. With --out its BUILD file must say the graph is of the
database's build; a dataload running in it, or one that has run since for
another build, is refused. Queries are run on the Neo4j store of the build:
with --neo-stores the plan says where a graph with queries to run gets it
from, the store kept there if it is of the build, or else the build's archive
in --neo-archives, unpacked in its place.
"""
from __future__ import annotations

import argparse
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
sys.path.insert(0, os.path.join(HERE, "..", "nextflow", "processes", "08_create_postgres"))
import build_id
import grebi_queries as gq
import load_postgres as lp


def neo_store(graph, build, neo_stores, neo_archives=None) -> dict:
    """
    Where the queries of a graph get the Neo4j store of its build from. One
    store is kept for each graph: it is used when it is of the build ("kept");
    otherwise the build's archive is unpacked ("unpack"), in the place of the
    store of an earlier build when one is there ("replace").
    """
    store = os.path.join(neo_stores, f"{graph}_neo4j")
    there = None
    if os.path.exists(os.path.join(store, "BUILD")):
        kept = build_id.read_build(os.path.join(store, "BUILD"))
        if kept["id"] == build:
            return {"action": "kept", "path": store}
        there = f"of build {build_id.describe(kept)}"
    elif os.path.isdir(store):
        there = "not a whole store (it has no BUILD file)"

    archive = os.path.join(neo_archives, f"{graph}_neo4j.tar.xz") if neo_archives else None
    if not archive or not os.path.exists(archive):
        raise lp.LoadError(
            f"there is no Neo4j store of build {build} to run the queries of {graph} on: {store} is "
            f"{there or 'not there'}, and there is no archive {archive or '(no --neo-archives)'} to unpack one from")
    archives_build = os.path.join(neo_archives, "BUILD")
    if os.path.exists(archives_build):
        of = build_id.read_release_build(archives_build, graph)
        if not of or of["id"] != build:
            raise lp.LoadError(
                f"the archive of {graph} in {neo_archives} is of {'build ' + build_id.describe(of) if of else 'no build'} "
                f"and the database's {graph} is of build {build}: queries are run on the store of the database's build")
    plan = {"action": "replace" if there else "unpack", "path": store, "archive": archive}
    if there:
        plan["replaces"] = there
    return plan


def check_out_dir(graph, build, out_dir) -> None:
    """The out/ directory an update works in is of the graph's build, or the update is refused."""
    build_file = os.path.join(out_dir, "BUILD")
    if not os.path.exists(build_file):
        raise lp.LoadError(
            f"{out_dir} has no BUILD file, so it does not say which build its files are of: a dataload is "
            f"running in it, or it was made before builds had an identity (dataload/scripts/stamp_build.py)")
    of = build_id.read_release_build(build_file, graph)
    if not of or of["id"] != build:
        raise lp.LoadError(
            f"{out_dir} holds {'build ' + build_id.describe(of) if of else 'no build'} of {graph} and the database's "
            f"{graph} is of build {build}: an update works in the out/ directory of the database's build")


def check_stack_queries(directory, psql_base=None) -> None:
    """A stack's database is updated only once the stack has loaded its queries/ directory.

    The stack loads the directory when it starts unless it is the one it loaded
    before. Started for the first time after an update, it would put the
    release's tables over what the update loaded and drop what the update added.
    """
    found = lp.discover_query_tables(directory)
    if not found:
        return
    loaded = (lp.psql_query("select fingerprint from graph_queries_directory", psql_base)
              if lp.table_exists("graph_queries_directory", psql_base) else [])
    if loaded != [lp.directory_fingerprint(found)]:
        raise lp.LoadError(
            f"the stack has not loaded the query tables of {directory} yet: it does when it starts, and "
            f"would then put them over what an update loaded. Start the stack once, stop it, and update then")


def make_plan(templates_dir, subgraphs, only=None, neo_stores=None, neo_archives=None, out_dir=None,
              stack_queries=None, psql_base=None) -> dict:
    templates = gq.load_templates(templates_dir)
    if stack_queries:
        check_stack_queries(stack_queries, psql_base)
    builds = lp.graph_builds(psql_base)
    graphs = {}
    for graph in subgraphs:
        if graph not in builds:
            raise lp.LoadError(f"the database has no graph {graph}")
        build = builds[graph]
        if not build:
            raise lp.LoadError(
                f"the database does not say which build its graph {graph} is of (it was loaded before builds "
                f"had an identity); stamp it first (dataload/scripts/stamp_build.py)")
        if out_dir:
            check_out_dir(graph, build, out_dir)

        materialised = gq.materialised_for(templates, graph)
        errors = gq.derive_all(materialised)
        if errors:
            raise lp.LoadError("; ".join(f"{q}: {e}" for q, e in errors.items()))
        wanted = gq.query_hashes(templates, graph, build)
        loaded = {q: v["query_hash"] for q, v in lp.loaded_queries(graph, psql_base).items()}
        graph_only = [q for q in only if q in wanted] if only else None
        if only and not graph_only:
            # the subset names no query of this graph: it is left alone
            plan = {"new": [], "changed": [], "unchanged": [], "removed": []}
        else:
            plan = gq.plan(wanted, loaded, graph_only)
        plan["build"] = {"id": build, "name": build_id.build_name(build)}
        # what the database holds, whatever the plan is kept to: an update packs these, less what it removes
        plan["loaded"] = loaded
        if neo_stores and (plan["new"] or plan["changed"]):
            plan["neo_store"] = neo_store(graph, build, neo_stores, neo_archives)
        graphs[graph] = plan
    if only:
        known = {q for g in subgraphs for q in gq.materialised_for(templates, g)}
        unknown = sorted(set(only) - known)
        if unknown:
            raise lp.LoadError("not materialised templates of these graphs: " + ", ".join(unknown))
    return {
        "graphs": graphs,
        "to_run": {g: sorted(p["new"] + p["changed"]) for g, p in graphs.items()},
        "to_remove": {g: p["removed"] for g, p in graphs.items()},
        "nothing_to_do": all(not (p["new"] or p["changed"] or p["removed"]) for p in graphs.values()),
    }


def describe(plan: dict) -> str:
    lines = []
    for graph, p in plan["graphs"].items():
        lines.append(f"{graph} (build {p['build']['name']}, {p['build']['id']})")
        for what in ("new", "changed", "removed", "unchanged"):
            ids = p[what]
            if what == "unchanged":
                lines.append(f"  {len(ids)} unchanged")
            elif ids:
                lines.append(f"  {len(ids)} {what}: {', '.join(ids)}")
        store = p.get("neo_store")
        if store and store["action"] == "kept":
            lines.append(f"  Neo4j store: {store['path']}, which is of this build")
        elif store and store["action"] == "unpack":
            lines.append(f"  Neo4j store: to be unpacked from {store['archive']} to {store['path']}")
        elif store:
            lines.append(f"  Neo4j store: {store['path']} is {store['replaces']}; "
                         f"to be replaced from {store['archive']}")
    lines.append("Nothing to do." if plan["nothing_to_do"] else
                 f"{sum(len(v) for v in plan['to_run'].values())} to run, "
                 f"{sum(len(v) for v in plan['to_remove'].values())} to remove.")
    return "\n".join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Plan an update of a database's materialised queries")
    parser.add_argument("--templates", required=True)
    parser.add_argument("--subgraphs", required=True, help="comma-separated")
    parser.add_argument("--only", default="", help="query ids to keep the plan to, comma-separated")
    parser.add_argument("--neo-stores", help="where the unpacked Neo4j stores are kept, one for each graph")
    parser.add_argument("--neo-archives", help="where the Neo4j archives of the build are ({graph}_neo4j.tar.xz)")
    parser.add_argument("--out", help="the out/ directory of the build, which the update works in")
    parser.add_argument("--stack-queries", help="the queries/tables of the stack whose database this is")
    parser.add_argument("-o", "--output")
    args = parser.parse_args(argv)
    try:
        plan = make_plan(args.templates, [g for g in args.subgraphs.split(",") if g],
                         [q.strip() for q in args.only.split(",") if q.strip()] or None,
                         args.neo_stores, args.neo_archives, args.out, args.stack_queries)
    except (lp.LoadError, ValueError) as e:
        sys.exit(f"ERROR: {e}")
    print(describe(plan))
    if args.output:
        with open(args.output, "w") as f:
            json.dump(plan, f, indent=2)
            f.write("\n")


if __name__ == "__main__":
    main()
