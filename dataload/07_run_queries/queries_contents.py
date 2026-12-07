#!/usr/bin/env python3
"""
What a queries.tar.xz holds, said without packing or unpacking it: the query
tables by the hash of their query, and the templates by their content.

    queries_contents.py <release/queries> > queries_contents.json

The file is published beside the archive. An update of the queries that would
pack the same tables and templates again (nothing was run or removed, no
template edited) finds that it need not: packing every table costs far more
than a small update does.
"""
import glob
import hashlib
import json
import os
import sys


def contents(queries_dir: str) -> dict:
    tables = {}
    for meta in sorted(glob.glob(os.path.join(queries_dir, "tables", "matq_*.json"))):
        with open(meta) as f:
            tables[os.path.basename(meta)[:-len(".json")]] = json.load(f).get("query_hash")
    templates = hashlib.sha256()
    root = os.path.join(queries_dir, "query_templates")
    for directory, dirs, files in os.walk(root):
        dirs.sort()
        for name in sorted(files):
            path = os.path.join(directory, name)
            templates.update(os.path.relpath(path, root).encode() + b"\0")
            with open(path, "rb") as f:
                templates.update(hashlib.sha256(f.read()).digest())
    return {"tables": tables, "templates": templates.hexdigest()}


if __name__ == "__main__":
    json.dump(contents(sys.argv[1]), sys.stdout, indent=2, sort_keys=True)
    sys.stdout.write("\n")
