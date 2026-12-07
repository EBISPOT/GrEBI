#!/usr/bin/env python3
"""
Puts together what a queries.tar.xz holds after an update of the queries, and
takes out of out/ what the update removed, so that what is published is what
the database holds.

    assemble_queries.py --out <out> --plan queries_plan.json --tables <release/queries/tables>

The tables the update made are already in --tables (the task links them
there). This adds, from out/query_tables, the tables the update did not
change: for a graph of the plan, those the database held when the plan was
made and still holds (the query and the hash of its row of graph_queries);
for a graph the plan does not cover, those of the build out/BUILD says the
graph is of. Nothing else in out/query_tables goes in: a dataload into the
same out/ does not clear it, so it can hold tables of queries long gone and
of builds before.

Of the queries the plan removes, the table files and the download tables
leave out/, and the list of the graph's queries (queries.json) loses them.
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
import build_id


def table_files(meta_file: str) -> list[str]:
    """The files of the table a <table>.json describes."""
    return sorted(glob.glob(meta_file[:-len(".json")] + ".*"))


def forget_removed(out_dir: str, plan: dict) -> list[str]:
    """Take what the plan removes out of out/. Returns the files removed."""
    removed_files = []
    for graph, removed in plan["to_remove"].items():
        if not removed:
            continue
        for meta in glob.glob(os.path.join(out_dir, "query_tables", graph, "matq_*.json")):
            with open(meta) as f:
                query_id = json.load(f).get("id")
            if query_id in removed:
                removed_files += table_files(meta)
        for query_id in removed:
            for suffix in (".csv.gz", ".parquet"):
                f = os.path.join(out_dir, "query_results", graph, query_id + suffix)
                if os.path.lexists(f):
                    removed_files.append(f)
        # the list of the graph's queries, which a release publishes
        listing = os.path.join(out_dir, "query_results", graph, "queries.json")
        if os.path.exists(listing):
            with open(listing) as f:
                queries = json.load(f)
            kept = [q for q in queries if q.get("id") not in removed]
            if len(kept) != len(queries):
                # not in place: the file is a link into the directory of the task that wrote it
                with open(listing + ".new", "w") as f:
                    json.dump(kept, f, skipkeys=True)
                os.replace(listing + ".new", listing)
    for f in removed_files:
        os.remove(f)
    return removed_files


def unchanged_tables(out_dir: str, plan: dict) -> list[str]:
    """The files in out/query_tables of the tables the database holds and the update did not make."""
    builds = {}
    build_file = os.path.join(out_dir, "BUILD")
    files = []
    for graph_dir in sorted(glob.glob(os.path.join(out_dir, "query_tables", "*"))):
        graph = os.path.basename(graph_dir)
        planned = plan["graphs"].get(graph)
        if planned is None and graph not in builds:
            of = build_id.read_release_build(build_file, graph) if os.path.exists(build_file) else None
            builds[graph] = of["id"] if of else None
        for meta in sorted(glob.glob(os.path.join(graph_dir, "matq_*.json"))):
            with open(meta) as f:
                entry = json.load(f)
            if planned is not None:
                held = (planned["loaded"].get(entry.get("id")) == entry.get("query_hash")
                        and entry.get("id") not in planned["removed"])
            else:
                held = builds[graph] is not None and (entry.get("build") or {}).get("id") == builds[graph]
            if held:
                files += table_files(meta)
    return files


def main(argv=None):
    parser = argparse.ArgumentParser(description="Assemble the query tables of a queries.tar.xz after an update")
    parser.add_argument("--out", required=True, help="the out/ directory of the build")
    parser.add_argument("--plan", required=True)
    parser.add_argument("--tables", required=True, help="where the archive's tables are put together")
    args = parser.parse_args(argv)
    with open(args.plan) as f:
        plan = json.load(f)
    out_dir = os.path.realpath(args.out)

    for f in forget_removed(out_dir, plan):
        print("removed", f)
    # a table the update made takes the place of the one out/ still has
    made = {name[:-len(".json")] for name in os.listdir(args.tables) if name.endswith(".json")}
    added = set()
    for f in unchanged_tables(out_dir, plan):
        table = os.path.basename(f).rsplit(".", 1)[0]
        if table not in made:
            os.symlink(f, os.path.join(args.tables, os.path.basename(f)))
            added.add(table)
    print(f"{len(made)} tables the update made, {len(added)} it did not change")


if __name__ == "__main__":
    main()
