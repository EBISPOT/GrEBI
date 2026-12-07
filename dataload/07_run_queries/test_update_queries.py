#!/usr/bin/env python3
"""
Tests of the plan and the check of an update of queries, against a real
PostgreSQL (started as for test_load_postgres, whose fixtures these borrow):

    docker run --rm -v "$PWD:$PWD" -w "$PWD/dataload/07_run_queries" \\
        --entrypoint python3 ghcr.io/ebispot/grebi_combined:dev -m unittest test_update_queries
"""

import json
import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "nextflow", "processes", "08_create_postgres"))
import test_load_postgres as fixtures
import load_postgres as lp
import grebi_materialise as gm
import plan_queries
import check_queries

setUpModule = fixtures.setUpModule
tearDownModule = fixtures.tearDownModule

TEMPLATE = """\
title: {title}
graphs: [g1]
cypher_match_fragment: |-
  MATCH (thing)-[:`biolink:broad_match`*0..1]->(root)-[:sourceId]->(:Id {{id: $thing_id}})
cypher_return_fragment: |-
  RETURN DISTINCT thing {{ .id }} AS thing{extra}
params:
  - param_id: thing_id
    param_type: SourceId
    values_under: 'x:root'
result_columns:
  - column_id: thing
    column_type: GraphNodeId
examples:
  - title: an example
    params:
      thing_id: x:1
"""


class UpdateTest(fixtures.LoaderTest):
    def setUp(self):
        super().setUp()
        self.templates = tempfile.mkdtemp(prefix="grebi_templates_")
        self.addCleanup(shutil.rmtree, self.templates, True)

    def template(self, query_id, title="A query", extra=""):
        Path(self.templates, query_id + ".yaml").write_text(TEMPLATE.format(title=title, extra=extra))

    def hash(self, query_id):
        import grebi_queries as gq
        return gm.query_hash(gq.load_templates(self.templates)[query_id], "g1", query_id, "build-1")

    def load(self, query_id, query_hash=None, rows=((1, "n1", "x"),)):
        fixtures.query_table(self.dir, "g1", query_id, query_hash or self.hash(query_id), list(rows))
        lp.load_queries(self.dir)


class TestPlan(UpdateTest):
    def test_the_plan_compares_the_templates_with_what_the_database_holds(self):
        for query_id in ("same", "edited", "added"):
            self.template(query_id)
        self.load("same")
        self.load("edited", "the-hash-of-an-earlier-form")
        self.load("dropped", "h")

        plan = plan_queries.make_plan(self.templates, ["g1"])
        self.assertEqual(plan["graphs"]["g1"]["new"], ["added"])
        self.assertEqual(plan["graphs"]["g1"]["changed"], ["edited"])
        self.assertEqual(plan["graphs"]["g1"]["unchanged"], ["same"])
        self.assertEqual(sorted(plan["graphs"]["g1"]["loaded"]), ["dropped", "edited", "same"])
        self.assertEqual(plan["graphs"]["g1"]["removed"], ["dropped"])
        self.assertEqual(plan["graphs"]["g1"]["build"], {"id": "build-1", "name": plan_queries.build_id.build_name("build-1")})
        self.assertEqual(plan["to_run"], {"g1": ["added", "edited"]})
        self.assertEqual(plan["to_remove"], {"g1": ["dropped"]})
        self.assertFalse(plan["nothing_to_do"])
        text = plan_queries.describe(plan)
        self.assertIn("1 new: added", text)
        self.assertIn("1 removed: dropped", text)
        self.assertIn("2 to run, 1 to remove.", text)

    def test_what_people_read_of_a_template_changes_nothing(self):
        self.template("same")
        self.load("same")
        self.template("same", title="Another title")
        plan = plan_queries.make_plan(self.templates, ["g1"])
        self.assertTrue(plan["nothing_to_do"])
        self.assertIn("Nothing to do.", plan_queries.describe(plan))
        # what it returns does
        self.template("same", extra=", thing.name AS name")
        self.assertEqual(plan_queries.make_plan(self.templates, ["g1"])["to_run"], {"g1": ["same"]})

    def test_a_subset_plans_only_what_it_names(self):
        for query_id in ("a", "b"):
            self.template(query_id)
        self.load("dropped", "h")
        plan = plan_queries.make_plan(self.templates, ["g1", "g2"], only=["a"])
        self.assertEqual(plan["to_run"], {"g1": ["a"], "g2": []})
        self.assertEqual(plan["to_remove"], {"g1": [], "g2": []})
        with self.assertRaises(lp.LoadError):
            plan_queries.make_plan(self.templates, ["g1"], only=["nope"])

    def test_a_database_that_does_not_say_its_build_is_refused(self):
        self.template("a")
        with self.assertRaises(lp.LoadError) as refused:
            plan_queries.make_plan(self.templates, ["g9"])
        self.assertIn("has no graph g9", str(refused.exception))

        fixtures.sql("UPDATE graph_metadata SET build_id = NULL WHERE graph = 'g1';")
        with self.assertRaises(lp.LoadError) as refused:
            plan_queries.make_plan(self.templates, ["g1"])
        self.assertIn("stamp it first", str(refused.exception))

    def test_an_update_works_in_the_out_directory_of_the_databases_build(self):
        self.template("a")
        out = tempfile.mkdtemp(prefix="grebi_out_")
        self.addCleanup(shutil.rmtree, out, True)

        def planned():
            return plan_queries.make_plan(self.templates, ["g1"], out_dir=out)

        # a dataload takes the BUILD file away when it starts and writes it again when it has its builds
        with self.assertRaises(lp.LoadError) as refused:
            planned()
        self.assertIn("has no BUILD file", str(refused.exception))
        # a dataload since, for another build
        Path(out, "BUILD").write_text(json.dumps({"graphs": {"g1": {"id": "build-2", "name": "z"}}}))
        with self.assertRaises(lp.LoadError) as refused:
            planned()
        self.assertIn("holds build z (build-2) of g1", str(refused.exception))
        # the out/ of a dataload that did not build the graph
        Path(out, "BUILD").write_text(json.dumps({"graphs": {"g7": {"id": "build-1", "name": "y"}}}))
        with self.assertRaises(lp.LoadError) as refused:
            planned()
        self.assertIn("holds no build of g1", str(refused.exception))

        Path(out, "BUILD").write_text(json.dumps({"graphs": {"g1": {"id": "build-1", "name": "y"}}}))
        self.assertEqual(planned()["to_run"], {"g1": ["a"]})

    def test_a_stack_is_updated_only_once_it_has_loaded_its_own_queries(self):
        self.template("a")
        queries = tempfile.mkdtemp(prefix="grebi_stack_queries_")
        self.addCleanup(shutil.rmtree, queries, True)
        fixtures.query_table(queries, "g1", "a", self.hash("a"), [(1, "n1", "x")])

        def planned():
            return plan_queries.make_plan(self.templates, ["g1"], stack_queries=queries)

        # unpacked and never started: its first start would undo the update
        with self.assertRaises(lp.LoadError) as refused:
            planned()
        self.assertIn("has not loaded the query tables", str(refused.exception))
        # the stack starts, and loads its queries/
        lp.load_queries(queries, prune=True, if_changed=True)
        self.assertTrue(planned()["nothing_to_do"])
        # a newer queries/ unpacked in its place and not yet loaded
        fixtures.query_table(queries, "g1", "b", "h", [(1, "n1", "x")])
        with self.assertRaises(lp.LoadError):
            planned()

    def test_the_plan_says_where_the_neo4j_store_of_the_build_comes_from(self):
        self.template("a")
        stores = tempfile.mkdtemp(prefix="grebi_stores_")
        archives = tempfile.mkdtemp(prefix="grebi_archives_")
        self.addCleanup(shutil.rmtree, stores, True)
        self.addCleanup(shutil.rmtree, archives, True)
        store = os.path.join(stores, "g1_neo4j")
        archive = os.path.join(archives, "g1_neo4j.tar.xz")

        def planned():
            return plan_queries.make_plan(self.templates, ["g1"], neo_stores=stores, neo_archives=archives)

        # no store kept and no archive: there is nothing to run the queries on
        with self.assertRaises(lp.LoadError) as refused:
            planned()
        self.assertIn("no Neo4j store of build build-1", str(refused.exception))
        self.assertIn("is not there", str(refused.exception))

        # the archive of the build is unpacked the first time
        Path(archive).write_text("")
        self.assertEqual(planned()["graphs"]["g1"]["neo_store"], {"action": "unpack", "path": store, "archive": archive})
        self.assertIn(f"to be unpacked from {archive}", plan_queries.describe(planned()))

        # and kept: the next update uses it
        os.makedirs(store)
        Path(store, "BUILD").write_text(json.dumps({"id": "build-1", "name": "x"}))
        os.remove(archive)
        self.assertEqual(planned()["graphs"]["g1"]["neo_store"], {"action": "kept", "path": store})

        # after a dataload the store kept is of the build before: the new archive takes its place
        Path(store, "BUILD").write_text(json.dumps({"id": "build-0", "name": "calm_turing"}))
        with self.assertRaises(lp.LoadError) as refused:
            planned()
        self.assertIn("is of build calm_turing (build-0), and there is no archive", str(refused.exception))
        Path(archive).write_text("")
        Path(archives, "BUILD").write_text(json.dumps({"graphs": {"g1": {"id": "build-1", "name": "y"}}}))
        store_plan = planned()["graphs"]["g1"]["neo_store"]
        self.assertEqual(store_plan["action"], "replace")
        self.assertIn("is of build calm_turing (build-0); to be replaced from", plan_queries.describe(planned()))

        # an archive of another build than the database's is not unpacked
        Path(archives, "BUILD").write_text(json.dumps({"graphs": {"g1": {"id": "build-2", "name": "z"}}}))
        with self.assertRaises(lp.LoadError) as refused:
            planned()
        self.assertIn("is of build z (build-2)", str(refused.exception))
        Path(archives, "BUILD").write_text(json.dumps({"graphs": {"g7": {"id": "build-1", "name": "y"}}}))
        with self.assertRaises(lp.LoadError) as refused:
            planned()
        self.assertIn("is of no build", str(refused.exception))

        # a graph with nothing to run needs no store
        self.load("a")
        self.assertNotIn("neo_store", planned()["graphs"]["g1"])

    def test_a_template_that_cannot_be_derived_stops_the_plan(self):
        self.template("ok")
        Path(self.templates, "broken.yaml").write_text("title: x\ngraphs: [g1]\nparams:\n  - param_id: thing_id\n    param_type: SourceId\n"
                                                         "cypher_match_fragment: MATCH (a)\ncypher_return_fragment: RETURN a\n")
        with self.assertRaises(lp.LoadError) as refused:
            plan_queries.make_plan(self.templates, ["g1"])
        self.assertIn("broken", str(refused.exception))


class TestCheck(UpdateTest):
    def test_a_loaded_table_has_the_rows_its_query_returned(self):
        self.template("a")
        self.load("a", rows=[(1, "n1", "x"), (2, "n2", "y")])
        self.assertIsNone(check_queries.check_rows("g1", "a"))
        self.assertEqual(check_queries.check_rows("g1", "never_loaded"), "has no row in graph_queries")

        fixtures.sql('DELETE FROM "matq_g1_a" WHERE row_number = 2;')
        self.assertEqual(check_queries.check_rows("g1", "a"), "matq_g1_a has 1 rows, the query returned 2")
        fixtures.sql('DROP TABLE "matq_g1_a";')
        self.assertEqual(check_queries.check_rows("g1", "a"), "its table matq_g1_a does not exist")

    def test_the_command_checks_every_planned_query_and_fails_if_any_is_wrong(self):
        for query_id in ("a", "b"):
            self.template(query_id)
        self.load("a")
        self.load("gone", "h")
        plan = Path(self.dir, "plan.json")
        plan.write_text(json.dumps({"to_run": {"g1": ["a"]}, "to_remove": {"g1": ["gone"]}}))
        with self.assertRaises(SystemExit):        # gone is still loaded
            check_queries.main(["--plan", str(plan), "--templates", self.templates])
        lp.remove_queries("g1", ["gone"])
        check_queries.main(["--plan", str(plan), "--templates", self.templates])
        plan.write_text(json.dumps({"to_run": {"g1": ["a", "b"]}, "to_remove": {}}))
        with self.assertRaises(SystemExit):        # b was planned and is not loaded
            check_queries.main(["--plan", str(plan), "--templates", self.templates])


if __name__ == "__main__":
    unittest.main()
