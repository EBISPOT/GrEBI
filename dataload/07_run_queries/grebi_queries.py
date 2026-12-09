#!/usr/bin/env python3
"""
The materialised queries of a graph, as files: which of the templates are to
be run, the store their results are kept in, and what a database holding some
of them still needs.

A results store keeps one directory per query, named by the query's hash
(grebi_materialise.query_hash), outside any task's working directory:

    <store>/<subgraph>/<query_id>/<query_hash>/results.jsonl
    <store>/<subgraph>/<query_id>/<query_hash>/metadata.json

A directory appears there only once its query has passed its checks, so what
is in the store is finished, and a query whose hash is there is not run again.

Pure functions over files and dicts, so that they are tested without Neo4j or
PostgreSQL (test_grebi_queries.py). The runner (run_queries.dockerpy), the
update workflow's plan (plan_queries.py) and the loader read them.
"""
from __future__ import annotations

import json
import os
import shutil
from pathlib import Path

import grebi_materialise as gm

RESULTS = "results.jsonl"
METADATA = "metadata.json"


# ---------------------------------------------------------------------------
# Templates
# ---------------------------------------------------------------------------

def load_templates(templates_dir) -> dict:
    """Every template under a directory by its id (the file's name), in id order.

    Templates live in subdirectories (disease/, gwas/); files starting with an
    underscore (_topics.yaml) are not templates.
    """
    import yaml
    files = []
    for root, _dirs, names in os.walk(templates_dir):
        for name in names:
            if name.endswith(".yaml") and not name.startswith("_"):
                files.append(os.path.join(root, name))
    templates = {}
    for file in sorted(files, key=lambda p: (os.path.basename(p), p)):
        query_id = Path(file).stem
        if query_id in templates:
            continue  # the API serves the first of a duplicated id, too
        with open(file) as f:
            templates[query_id] = yaml.safe_load(f)
    return templates


def materialised_for(templates: dict, subgraph: str) -> dict:
    """The templates materialised for a subgraph: {query_id: template}."""
    return {
        query_id: template for query_id, template in templates.items()
        if gm.is_materialised(template) and gm.runs_for_subgraph(template, subgraph)
    }


def derive_all(templates: dict) -> dict:
    """{query_id: error} for every template that cannot be derived, so that
    they are all known at once, in seconds, before any query runs."""
    errors = {}
    for query_id, template in templates.items():
        try:
            gm.query_to_run(template)
            gm.serving_metadata(template)
        except Exception as e:  # noqa: BLE001 - whatever is wrong with it is the report
            errors[query_id] = str(e)
    return errors


def query_hashes(templates: dict, subgraph: str, build_id: str) -> dict:
    """{query_id: query_hash} of the subgraph's materialised templates in a build."""
    return {
        query_id: gm.query_hash(template, subgraph, query_id, build_id)
        for query_id, template in materialised_for(templates, subgraph).items()
    }


def query_metadata(template: dict, subgraph: str, query_id: str, build: dict, cypher: str) -> dict:
    """What is recorded of a query beside its rows, apart from how the run went.

    `table` and `columns` describe the typed storage table the rows go into,
    computed once here: the writer of the table, the loader and the API read
    them from this rather than deriving them again.
    """
    settings = gm._settings(template)
    metadata = {
        "id": query_id,
        "subgraph": subgraph,
        "title": template.get("title"),
        "description": template.get("description"),
        "uses_datasources": settings.get("uses_datasources"),
        "table": gm.table_name(subgraph, query_id),
        "columns": gm.storage_columns(template),
        "query_hash": gm.query_hash(template, subgraph, query_id, build["id"]),
        "build": {"id": build["id"], "name": build.get("name")},
    }
    # A standalone query keeps its body, as the browsable tables always showed it.
    if gm.is_standalone(template):
        metadata["cypher_query"] = cypher
    metadata.update(gm.serving_metadata(template))
    return metadata


# ---------------------------------------------------------------------------
# The results store
# ---------------------------------------------------------------------------

def store_dir(store, subgraph: str, query_id: str, query_hash: str) -> Path:
    return Path(store) / subgraph / query_id / query_hash


def in_store(store, subgraph: str, query_id: str, query_hash: str) -> bool:
    d = store_dir(store, subgraph, query_id, query_hash)
    return (d / RESULTS).is_file() and (d / METADATA).is_file()


def staging_dir(store, subgraph: str, query_id: str, query_hash: str) -> Path:
    """Where a query's results are written while it runs: beside its place in
    the store, on the same filesystem, so that finishing it is one rename."""
    d = Path(store) / subgraph / query_id / f".running-{query_hash}"
    if d.exists():
        shutil.rmtree(d)  # what an interrupted run left
    d.mkdir(parents=True)
    return d


def commit_to_store(store, subgraph: str, query_id: str, query_hash: str, staged: Path, metadata: dict) -> Path:
    """Put a finished query in the store and drop what it replaces.

    The metadata is written last and the directory renamed into place, so a
    directory under its hash is always whole. Results of the same query under
    other hashes are of an earlier form of the template or of another build,
    and are removed: the store holds one result per query.
    """
    with open(staged / METADATA, "w") as f:
        json.dump(metadata, f, skipkeys=True)
    final = store_dir(store, subgraph, query_id, query_hash)
    if final.exists():
        shutil.rmtree(final)
    os.rename(staged, final)
    for other in final.parent.iterdir():
        if other.is_dir() and other.name != query_hash:
            shutil.rmtree(other, ignore_errors=True)
    return final


def stored_metadata(store, subgraph: str, query_id: str, query_hash: str) -> dict:
    with open(store_dir(store, subgraph, query_id, query_hash) / METADATA) as f:
        return json.load(f)


def forget_other_builds(store, subgraph: str, build: dict) -> list:
    """Remove a subgraph's results of other builds than this one: they name
    the nodes of a graph that has been made again since, and no query of this
    build will ever have their hash. (A query that is run replaces its own
    earlier results; this is for the ones whose templates are gone, which
    would otherwise stay for good.) Returns the query ids that lost results.

    The tasks that share out a graph's queries each do this as they start, at
    the same time: a directory another of them has just removed, or has just
    begun a query in, is left to it.
    """
    forgotten = []
    root = Path(store) / subgraph
    if not root.is_dir():
        return forgotten
    for query_dir in sorted(p for p in root.iterdir() if p.is_dir()):
        try:
            results = sorted(p for p in query_dir.iterdir() if p.is_dir() and not p.name.startswith(".running-"))
        except OSError:
            continue
        for result in results:
            try:
                with open(result / METADATA) as f:
                    of = (json.load(f).get("build") or {}).get("id")
            except FileNotFoundError:
                if not result.exists():
                    continue    # removed by another task since it was listed
                of = None
            except (OSError, ValueError):
                of = None
            if of != build["id"]:
                shutil.rmtree(result, ignore_errors=True)
                forgotten.append(query_dir.name)
        try:
            if not any(query_dir.iterdir()):
                query_dir.rmdir()
        except OSError:
            pass
    return forgotten


# ---------------------------------------------------------------------------
# What a database still needs
# ---------------------------------------------------------------------------

def plan(wanted: dict, loaded: dict, only=None) -> dict:
    """What to do to a graph's queries so that a database has what the templates ask for.

    wanted: {query_id: query_hash} from the templates (query_hashes)
    loaded: {query_id: query_hash} of the tables the database holds
    only:   query ids to keep the plan to; none means all of them

    Returns the query ids, sorted, that are `new` (no table), `changed` (a
    table of another hash), `unchanged`, and `removed` (a table whose template
    is gone or no longer materialised for the graph). A subset never removes.
    """
    only = set(only) if only else None
    if only is not None:
        unknown = sorted(only - set(wanted))
        if unknown:
            raise ValueError("not materialised templates of this graph: " + ", ".join(unknown))
    chosen = {q: h for q, h in wanted.items() if only is None or q in only}
    return {
        "new": sorted(q for q in chosen if q not in loaded),
        "changed": sorted(q for q, h in chosen.items() if q in loaded and loaded[q] != h),
        "unchanged": sorted(q for q, h in chosen.items() if loaded.get(q) == h),
        "removed": sorted(q for q in loaded if q not in wanted) if only is None else [],
    }
