#!/usr/bin/env python3
"""
The identity of a build.

A dataload assigns the ids of its nodes, and the results of a query name nodes
by those ids, so query results belong to the graph they were run on and to no
other. Each graph a dataload builds therefore has an identity, which
everything made from it carries: the graph metadata, a BUILD file in its Neo4j
store, the metadata of every query and the release.

The identity is the hash of the Nextflow task that made the graph's Neo4j
store (create_neo), which is what Nextflow itself decides by whether the store
is made again: a -resume that finds the store made keeps the identity, and
anything that makes the store again, in the same Nextflow session or another,
gives a new one. (The session id alone would not do: the dataload is always
run with -resume, so a graph rebuilt after a fix has its session's id still.)
That id is what is compared. Beside it are a name made from it for people to
say, in the style of Docker's container names (brave_lovelace), and the
session id of the run, to find its logs by.

    build_id.py new --id <id> [--session-id <id>] -o build.json
    build_id.py stamp-metadata build.json graph_metadata.json > <graph>_metadata.json
    build_id.py release -o BUILD <graph>_build.json ...
    build_id.py name <id>
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from datetime import datetime, timezone

ADJECTIVES = [
    "able", "agile", "amber", "ample", "apt", "bold", "brave", "bright", "brisk", "calm",
    "candid", "clear", "clever", "crisp", "daring", "deft", "eager", "early", "earnest", "even",
    "fair", "fleet", "fond", "frank", "gentle", "glad", "grand", "hardy", "hearty", "honest",
    "jolly", "keen", "kind", "lively", "lucid", "merry", "mild", "modest", "neat", "nimble",
    "noble", "patient", "plain", "proud", "quick", "quiet", "ready", "robust", "serene", "sharp",
    "shrewd", "sincere", "steady", "sturdy", "subtle", "sunny", "swift", "tidy", "true", "vivid",
    "warm", "wise", "witty", "zesty",
]

# People of the life sciences and of computing.
NAMES = [
    "anning", "avery", "babbage", "barre", "berners", "blackburn", "borlaug", "boveri", "brenner", "carson",
    "chargaff", "crick", "curie", "darwin", "dayhoff", "doudna", "elion", "fisher", "fleming", "franklin",
    "galton", "goodall", "haldane", "hamilton", "hodgkin", "hooke", "hopper", "jacob", "jenner", "kimura",
    "knuth", "koch", "lamarr", "leavitt", "levi", "linnaeus", "liskov", "lovelace", "lyon", "margulis",
    "mcclintock", "mendel", "meselson", "mitchell", "monod", "morgan", "neumann", "nightingale", "nurse", "pasteur",
    "pauling", "perutz", "ritchie", "salk", "sanger", "shannon", "stevens", "sulston", "turing", "tu",
    "varmus", "wallace", "wilkins", "yalow",
]


def build_name(build_id: str) -> str:
    """The name of a build: an adjective and a surname, the same for the same id."""
    digest = hashlib.sha256(build_id.encode()).digest()
    adjective = ADJECTIVES[int.from_bytes(digest[0:4], "big") % len(ADJECTIVES)]
    name = NAMES[int.from_bytes(digest[4:8], "big") % len(NAMES)]
    return f"{adjective}_{name}"


def new_build(build_id: str, session_id: str | None = None, created: str | None = None) -> dict:
    if not build_id or not build_id.strip():
        raise ValueError("a build needs an id")
    build_id = build_id.strip()
    build = {"id": build_id, "name": build_name(build_id)}
    if session_id and session_id.strip():
        build["session_id"] = session_id.strip()
    build["created"] = created or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return build


def read_build(path: str) -> dict:
    """A build from a build.json or a BUILD file; it must have an id."""
    with open(path) as f:
        build = json.load(f)
    if not isinstance(build, dict) or not build.get("id"):
        raise ValueError(f"{path} is not a build: it has no id")
    return build


def same_build(a: dict | None, b: dict | None) -> bool:
    """Two things are of one build when they carry the same id."""
    return bool(a) and bool(b) and bool(a.get("id")) and a.get("id") == b.get("id")


def describe(build: dict | None) -> str:
    if not build or not build.get("id"):
        return "no build"
    return f"{build.get('name') or build_name(build['id'])} ({build['id']})"


def release_builds(build_files: list[str]) -> dict:
    """The BUILD file of a release: the build of each of its graphs, from their
    <graph>_build.json files."""
    graphs = {}
    for path in build_files:
        name = os.path.basename(path)
        if not name.endswith("_build.json"):
            raise ValueError(f"{path} is not a <graph>_build.json")
        graphs[name[:-len("_build.json")]] = read_build(path)
    return {"graphs": dict(sorted(graphs.items()))}


def add_to_release(path: str, graph: str, build: dict) -> None:
    """Record the build of a graph in the BUILD file of a release, which is made if it is not there."""
    release = {"graphs": {}}
    if os.path.exists(path):
        with open(path) as f:
            release = json.load(f)
        if not isinstance(release, dict) or not isinstance(release.get("graphs"), dict):
            raise ValueError(f"{path} is not the BUILD file of a release")
    release["graphs"][graph] = build
    release["graphs"] = dict(sorted(release["graphs"].items()))
    with open(path, "w") as f:
        json.dump(release, f, indent=2)
        f.write("\n")


def read_release_build(path: str, graph: str) -> dict | None:
    """The build of a graph from the BUILD file of a release; None if it is not among its graphs."""
    with open(path) as f:
        release = json.load(f)
    build = (release.get("graphs") or {}).get(graph) if isinstance(release, dict) else None
    return build if build and build.get("id") else None


def main(argv=None):
    parser = argparse.ArgumentParser(description="The identity of a GrEBI build")
    commands = parser.add_subparsers(dest="command", required=True)

    new = commands.add_parser("new", help="write a build")
    new.add_argument("--id", required=True, help="what the build is compared by")
    new.add_argument("--session-id", help="the Nextflow session that made it")
    new.add_argument("-o", "--output", required=True)

    stamp = commands.add_parser("stamp-metadata", help="a graph's metadata with its build, on stdout")
    stamp.add_argument("build")
    stamp.add_argument("graph_metadata")

    release = commands.add_parser("release", help="the BUILD file of a release, from its graphs' builds")
    release.add_argument("builds", nargs="+", metavar="GRAPH_build.json")
    release.add_argument("-o", "--output", required=True)

    name = commands.add_parser("name", help="the name of an id's build")
    name.add_argument("id")

    args = parser.parse_args(argv)
    if args.command == "new":
        with open(args.output, "w") as f:
            json.dump(new_build(args.id, args.session_id), f, indent=2)
            f.write("\n")
    elif args.command == "stamp-metadata":
        build = read_build(args.build)
        with open(args.graph_metadata) as f:
            metadata = json.load(f)
        metadata["build"] = {k: build[k] for k in ("id", "name", "session_id", "created") if k in build}
        json.dump(metadata, sys.stdout, indent=2)
        sys.stdout.write("\n")
    elif args.command == "release":
        with open(args.output, "w") as f:
            json.dump(release_builds(args.builds), f, indent=2)
            f.write("\n")
    elif args.command == "name":
        print(build_name(args.id))


if __name__ == "__main__":
    main()
