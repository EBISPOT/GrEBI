#!/usr/bin/env python3
"""
Gives a graph built before builds had an identity one, so that its queries can
be updated without a dataload (dataload/nextflow/queries.nf): the same build
is written into the graph's unpacked Neo4j store and into the database, which
is what lets the results of one be loaded into the other.

    stamp_build.py --graph <graph> [--id <id>] [--session-id <id>] \
        --neo4j <the graph's unpacked store> --database --release <out>/BUILD \
        [--templates <query_templates>]

--id names the build; without it a new one is made. --session-id records the
Nextflow session that made the graph, if it is still known. With --build an
existing build file is used instead (the BUILD of a store already stamped, to
stamp the database with it).

--database stamps the graph in the database the PG* variables point at.
--templates is the query_templates directory the database's tables were built
from (the checkout the dataload ran from). With it each table is recorded with
the hash of its query, and a later update runs only what has changed since;
without it every query is recorded as legacy and the first update runs them all.

The store is the one the updates will run on: unpack the graph's archive where
the environment keeps its stores (--neo_stores of queries.nf) and stamp it there.
--release is the BUILD file of the build's out/ directory, which an update
reads to know that the files there (what linking reads, the query tables) are
of the database's build; the graph's build is added to it.

Only stamp a store and a database that are of the same dataload: nothing here
can tell.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import uuid

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(HERE, "..", "07_run_queries"))
sys.path.insert(0, os.path.join(HERE, "..", "nextflow", "processes", "08_create_postgres"))
import build_id


def stamp_store(neo4j_dir: str, build: dict) -> None:
    """Write the BUILD file of an unpacked Neo4j store."""
    if not os.path.isdir(os.path.join(neo4j_dir, "data")):
        raise ValueError(f"{neo4j_dir} is not a Neo4j store (it has no data/)")
    build_file = os.path.join(neo4j_dir, "BUILD")
    if os.path.exists(build_file):
        existing = build_id.read_build(build_file)
        if not build_id.same_build(existing, build):
            raise ValueError(f"{neo4j_dir} is already of build {build_id.describe(existing)}")
    with open(build_file, "w") as f:
        json.dump(build, f, indent=2)
        f.write("\n")
    print(f"{neo4j_dir}: build {build_id.describe(build)}")


def stamp_database(graph: str, build: dict, templates_dir: str | None) -> None:
    """Give the graph of the database of PG* the build, with the hash of each query the templates still derive."""
    import grebi_queries as gq
    import load_postgres as lp
    hashes = {}
    templates = gq.load_templates(templates_dir) if templates_dir else {}
    for query_id, template in gq.materialised_for(templates, graph).items():
        try:
            hashes[query_id] = gq.gm.query_hash(template, graph, query_id, build["id"])
        except Exception as e:  # noqa: BLE001 - a template that no longer derives has no hash
            print(f"{graph}: {query_id} has no hash ({e})")
    lp.stamp(graph, build, hashes)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Give a graph built before builds had an identity one")
    parser.add_argument("--graph", required=True)
    which = parser.add_mutually_exclusive_group()
    which.add_argument("--id", help="the identity to give the build (a new one without)")
    which.add_argument("--build", help="a build file to stamp with")
    parser.add_argument("--session-id", help="the Nextflow session that made the graph, if known")
    parser.add_argument("--neo4j", metavar="DIR", help="the graph's unpacked Neo4j store")
    parser.add_argument("--database", action="store_true", help="stamp the graph in the database of PG*")
    parser.add_argument("--templates", help="the query templates the database's tables were built from")
    parser.add_argument("--release", metavar="FILE", help="the BUILD file of the build's out/ directory")
    parser.add_argument("-o", "--output", help="also write the build here")
    args = parser.parse_args(argv)
    if not (args.neo4j or args.database or args.release or args.output):
        parser.error("nothing to stamp: give --neo4j, --database, --release or -o")

    try:
        if args.build:
            build = build_id.read_build(args.build)
        elif args.neo4j and os.path.exists(os.path.join(args.neo4j, "BUILD")) and not args.id:
            # a store stamped before: the database gets the same build
            build = build_id.read_build(os.path.join(args.neo4j, "BUILD"))
        else:
            build = build_id.new_build(args.id or uuid.uuid4().hex, args.session_id)
        if args.neo4j:
            stamp_store(args.neo4j, build)
        if args.database:
            stamp_database(args.graph, build, args.templates)
        if args.release:
            build_id.add_to_release(args.release, args.graph, build)
    except (ValueError, RuntimeError) as e:
        sys.exit(f"ERROR: {e}")
    if args.output:
        with open(args.output, "w") as f:
            json.dump(build, f, indent=2)
            f.write("\n")
    print(f"{args.graph}: build {build_id.describe(build)}")


if __name__ == "__main__":
    main()
