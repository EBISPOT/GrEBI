#!/usr/bin/env python3
"""
Checks the query tables an update loaded, as the dataload's integration tests
check a whole build:

  * each table has the rows its query returned (the count the runner recorded);
  * with --api-url, the API serves it: each example of the query's template
    returns rows through /query/{id}, once the API has read the table's row of
    graph_queries (it polls) and the templates it serves from.

    check_queries.py --plan plan.json --templates DIR [--api-url URL] [--wait SECONDS]

The database is the one the PG* environment variables point at. Exits
non-zero, having checked everything, if anything is wrong.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(HERE, "..", "nextflow", "processes", "08_create_postgres"))
import grebi_materialise as gm
import grebi_queries as gq
import load_postgres as lp


def check_rows(graph: str, query_id: str, psql_base=None) -> str | None:
    """What is wrong with the rows of a loaded query, or None."""
    rows = lp.psql_query(
        "select table_name || E'\\t' || coalesce(num_rows::text, '') from graph_queries"
        f" where graph = {lp.sql_literal(graph)} and query_id = {lp.sql_literal(query_id)}", psql_base)
    if not rows:
        return "has no row in graph_queries"
    table, _, expected = rows[0].partition("\t")
    if not lp.table_exists(table, psql_base):
        return f"its table {table} does not exist"
    actual = lp.psql_query(f'select count(*) from "{table}"', psql_base)[0]
    if expected and actual != expected:
        return f"{table} has {actual} rows, the query returned {expected}"
    return None


def api_get(url: str, params: dict):
    with urllib.request.urlopen(url + "?" + urllib.parse.urlencode(params), timeout=120) as response:
        return json.load(response)


def check_examples(api_url: str, graph: str, query_id: str, template: dict, wait: int) -> str | None:
    """What is wrong with how the API serves a query's examples, or None."""
    examples = template.get("examples") or []
    if gm.is_standalone(template) or not examples:
        return None
    allow_empty = bool(gm._settings(template).get("allow_empty"))
    deadline = time.time() + wait
    url = f"{api_url.rstrip('/')}/api/v1/graphs/{graph}/query/{query_id}"
    problems = []
    for example in examples:
        params = dict(example.get("params") or {}, size=1)
        while True:
            try:
                total = api_get(url, params).get("totalElements", 0)
                problem = None if (total > 0 or allow_empty) else f"example '{example.get('title')}' returns no rows"
            except urllib.error.HTTPError as e:
                problem = f"example '{example.get('title')}': HTTP {e.code} {e.read().decode(errors='replace')[:200]}"
            except Exception as e:  # noqa: BLE001
                problem = f"example '{example.get('title')}': {e}"
            # the API polls for new tables and templates: give it until the deadline
            if problem is None or time.time() >= deadline:
                break
            time.sleep(5)
        if problem:
            problems.append(problem)
    return "; ".join(problems) or None


def main(argv=None):
    parser = argparse.ArgumentParser(description="Check the query tables an update loaded")
    parser.add_argument("--plan", required=True)
    parser.add_argument("--templates", required=True)
    parser.add_argument("--api-url", default="", help="the API serving the database; without, only the rows are checked")
    parser.add_argument("--wait", type=int, default=180, help="seconds to give the API to pick a new table up")
    args = parser.parse_args(argv)

    with open(args.plan) as f:
        plan = json.load(f)
    templates = gq.load_templates(args.templates)
    failures = []
    checked = 0
    for graph, query_ids in plan["to_run"].items():
        for query_id in query_ids:
            checked += 1
            problem = check_rows(graph, query_id)
            if problem is None and args.api_url:
                problem = check_examples(args.api_url, graph, query_id, templates[query_id], args.wait)
            print(f"  {graph}:{query_id}: {problem or 'ok'}", flush=True)
            if problem:
                failures.append(f"{graph}:{query_id}: {problem}")
        for query_id in plan["to_remove"].get(graph, []):
            checked += 1
            still = lp.psql_query(
                f"select 1 from graph_queries where graph = {lp.sql_literal(graph)} and query_id = {lp.sql_literal(query_id)}")
            print(f"  {graph}:{query_id}: {'still loaded' if still else 'removed'}", flush=True)
            if still:
                failures.append(f"{graph}:{query_id}: was to be removed and is still loaded")
    print(f"{checked} queries checked, {len(failures)} wrong", flush=True)
    if failures:
        sys.exit(1)


if __name__ == "__main__":
    main()
