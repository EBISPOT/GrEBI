#!/usr/bin/env python3
"""Unit tests for the identity of a query, the results store and the plan (no Neo4j, no PostgreSQL)."""

import collections
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import grebi_materialise as gm
import grebi_queries as gq

BUILD = {"id": "11111111aaaa", "name": "brave_lovelace"}


def template(**changes):
    t = {
        "title": "Genes of a disease",
        "description": "d",
        "graphs": ["g1"],
        "cypher_match_fragment": "MATCH (disease)-[:`biolink:broad_match`*0..1]->(root)-[:sourceId]->(:Id {id: $disease_id})\n"
                                 "MATCH (gene)-[:assoc]->(disease)",
        "cypher_return_fragment": "RETURN DISTINCT disease { .id } AS disease, gene { .id } AS gene",
        "params": [{"param_id": "disease_id", "param_type": "SourceId", "values_under": "mondo:0000001"}],
        "result_columns": [{"column_id": "disease", "column_type": "GraphNodeId", "facet": True},
                           {"column_id": "gene", "column_type": "GraphNodeId"}],
        "examples": [{"title": "asthma", "params": {"disease_id": "mondo:0004979"}}],
    }
    t.update(changes)
    return t


class TestQueryHash(unittest.TestCase):
    def hash(self, t=None, subgraph="g1", query_id="q", build="11111111-aaaa"):
        return gm.query_hash(t or template(), subgraph, query_id, build)

    def test_is_stable_and_short(self):
        self.assertEqual(self.hash(), self.hash())
        self.assertRegex(self.hash(), r"^[0-9a-f]{32}$")

    def test_what_people_read_is_no_part_of_it(self):
        relabelled = template(title="Another title", description="another", topics=["x"],
                              examples=[{"title": "copd", "params": {"disease_id": "mondo:0005002"}}])
        self.assertEqual(self.hash(), self.hash(relabelled))
        # nor are the settings that only gate a run
        self.assertEqual(self.hash(), self.hash(template(materialise={"budget_rows": 5, "allow_empty": True})))

    def test_the_cypher_the_columns_and_the_serving_are(self):
        base = self.hash()
        self.assertNotEqual(base, self.hash(template(cypher_return_fragment="RETURN DISTINCT disease { .id } AS disease, gene { .id, .name } AS gene")))
        self.assertNotEqual(base, self.hash(template(params=[{"param_id": "disease_id", "param_type": "SourceId", "values_under": "mondo:0000002"}])))
        self.assertNotEqual(base, self.hash(template(result_columns=[{"column_id": "disease", "column_type": "GraphNodeId"},
                                                                    {"column_id": "gene", "column_type": "GraphNodeId"}])),
                            "a facet is a serving attribute of a column")
        # exact rather than descendants: another way of serving the same rows
        bare = template(cypher_match_fragment="MATCH (disease)-[:sourceId]->(:Id {id: $disease_id})\nMATCH (gene)-[:assoc]->(disease)")
        self.assertNotEqual(base, self.hash(bare))

    def test_the_build_the_graph_and_the_table_are(self):
        base = self.hash()
        self.assertNotEqual(base, self.hash(build="22222222-bbbb"), "rows name nodes by the ids of their build")
        self.assertNotEqual(base, self.hash(subgraph="g2"))
        self.assertNotEqual(base, self.hash(query_id="other"))

    def test_the_runner_version_is(self):
        base = self.hash()
        was = gm.RUNNER_VERSION
        try:
            gm.RUNNER_VERSION = "next"
            self.assertNotEqual(base, self.hash())
        finally:
            gm.RUNNER_VERSION = was

    def test_a_template_that_cannot_be_derived_has_none(self):
        with self.assertRaises(ValueError):
            self.hash(template(cypher_match_fragment="MATCH (gene)-[:assoc]->(disease)"))


class TestTemplates(unittest.TestCase):
    def test_templates_are_read_from_subdirectories_by_file_name(self):
        with tempfile.TemporaryDirectory() as d:
            os.makedirs(os.path.join(d, "disease"))
            Path(d, "disease", "b_query.yaml").write_text("title: B\nmaterialise: false\n")
            Path(d, "a_query.yaml").write_text("title: A\n")
            Path(d, "_topics.yaml").write_text("topics: []\n")
            Path(d, "notes.txt").write_text("x")
            templates = gq.load_templates(d)
        self.assertEqual(list(templates), ["a_query", "b_query"])
        self.assertEqual(templates["b_query"]["title"], "B")

    def test_materialised_for_a_subgraph(self):
        templates = {
            "here": template(),
            "elsewhere": template(graphs=["g2"]),
            "live": template(materialise=False),
            "allowed": template(graphs=["g2"], materialise={"run_for_subgraphs": ["g1"]}),
        }
        self.assertEqual(sorted(gq.materialised_for(templates, "g1")), ["allowed", "here"])
        self.assertEqual(sorted(gq.query_hashes(templates, "g1", "s")), ["allowed", "here"])

    def test_every_underivable_template_is_reported(self):
        templates = {"ok": template(),
                     "no_anchor": template(cypher_match_fragment="MATCH (gene)-[:assoc]->(disease)"),
                     "nothing": {"title": "x"}}
        errors = gq.derive_all(templates)
        self.assertEqual(sorted(errors), ["no_anchor", "nothing"])
        self.assertIn("anchor", errors["no_anchor"])

    def test_metadata_names_the_table_the_build_and_the_hash(self):
        m = gq.query_metadata(template(), "g1", "genes", BUILD, "MATCH ...")
        self.assertEqual(m["id"], "genes")
        self.assertEqual(m["table"], "matq_g1_genes")
        self.assertEqual(m["build"], BUILD)
        self.assertEqual(m["query_hash"], gm.query_hash(template(), "g1", "genes", BUILD["id"]))
        self.assertEqual(m["kind"], "parameterised")
        self.assertEqual(m["closure_key"], "nid")
        self.assertNotIn("cypher_query", m)
        standalone = {"title": "All", "result_columns": [{"column_id": "a", "column_type": "string"}],
                      "materialise": {"cypher": "RETURN 1 AS a", "uses_datasources": ["X"]}}
        m = gq.query_metadata(standalone, "g1", "all", BUILD, "RETURN 1 AS a")
        self.assertEqual((m["kind"], m["cypher_query"], m["uses_datasources"]), ("standalone", "RETURN 1 AS a", ["X"]))


class TestStore(unittest.TestCase):
    def test_a_query_is_in_the_store_once_committed_and_replaces_its_earlier_results(self):
        with tempfile.TemporaryDirectory() as store:
            self.assertFalse(gq.in_store(store, "g1", "q", "h1"))

            staged = gq.staging_dir(store, "g1", "q", "h1")
            (staged / gq.RESULTS).write_text('{"a": 1}\n')
            # written but not committed: an interrupted run leaves nothing a later run takes for done
            self.assertFalse(gq.in_store(store, "g1", "q", "h1"))

            final = gq.commit_to_store(store, "g1", "q", "h1", staged, {"id": "q", "num_results": 1})
            self.assertTrue(gq.in_store(store, "g1", "q", "h1"))
            self.assertEqual(final, Path(store) / "g1" / "q" / "h1")
            self.assertFalse(staged.exists())
            self.assertEqual(gq.stored_metadata(store, "g1", "q", "h1"), {"id": "q", "num_results": 1})

            # the template changes: its new result takes the place of the old
            staged = gq.staging_dir(store, "g1", "q", "h2")
            (staged / gq.RESULTS).write_text("")
            gq.commit_to_store(store, "g1", "q", "h2", staged, {"id": "q"})
            self.assertTrue(gq.in_store(store, "g1", "q", "h2"))
            self.assertFalse(gq.in_store(store, "g1", "q", "h1"))
            self.assertEqual(sorted(os.listdir(Path(store) / "g1" / "q")), ["h2"])

    def test_queries_and_graphs_are_kept_apart(self):
        with tempfile.TemporaryDirectory() as store:
            for sg, q in (("g1", "a"), ("g1", "b"), ("g2", "a")):
                staged = gq.staging_dir(store, sg, q, "h")
                (staged / gq.RESULTS).write_text("")
                gq.commit_to_store(store, sg, q, "h", staged, {"id": q, "subgraph": sg})
            self.assertTrue(all(gq.in_store(store, sg, q, "h") for sg, q in (("g1", "a"), ("g1", "b"), ("g2", "a"))))

    def test_what_an_interrupted_run_left_is_cleared(self):
        with tempfile.TemporaryDirectory() as store:
            staged = gq.staging_dir(store, "g1", "q", "h1")
            (staged / gq.RESULTS).write_text("half a result")
            again = gq.staging_dir(store, "g1", "q", "h1")
            self.assertEqual(os.listdir(again), [])
            # a directory without its metadata is not a result
            (Path(store) / "g1" / "q" / "h9").mkdir()
            (Path(store) / "g1" / "q" / "h9" / gq.RESULTS).write_text("")
            self.assertFalse(gq.in_store(store, "g1", "q", "h9"))


    def test_results_of_other_builds_are_forgotten(self):
        with tempfile.TemporaryDirectory() as store:
            def keep(query_id, query_hash, build, subgraph="g1"):
                staged = gq.staging_dir(store, subgraph, query_id, query_hash)
                (staged / gq.RESULTS).write_text("{}\n")
                gq.commit_to_store(store, subgraph, query_id, query_hash, staged, {"id": query_id, "build": build})

            earlier = {"id": "earlier", "name": "calm_turing"}
            keep("genes", "h1", BUILD)
            keep("dropped_template", "h2", earlier)
            keep("genes", "h3", earlier, subgraph="g2")
            running = gq.staging_dir(store, "g1", "traits", "h4")

            self.assertEqual(gq.forget_other_builds(store, "g1", BUILD), ["dropped_template"])
            self.assertTrue(gq.in_store(store, "g1", "genes", "h1"))
            self.assertFalse((Path(store) / "g1" / "dropped_template").exists())
            self.assertTrue(running.is_dir(), "a query that is running is left alone")
            self.assertTrue(gq.in_store(store, "g2", "genes", "h3"), "another graph's results are its own business")
            self.assertEqual(gq.forget_other_builds(store, "g1", BUILD), [])
            self.assertEqual(gq.forget_other_builds(store, "no_such_graph", BUILD), [])

    def test_tasks_forgetting_at_once_leave_each_other_be(self):
        """The tasks a graph's queries are shared out to each forget as they start."""
        with tempfile.TemporaryDirectory() as store:
            def keep(query_id, query_hash, build):
                staged = gq.staging_dir(store, "g1", query_id, query_hash)
                (staged / gq.RESULTS).write_text("{}\n")
                gq.commit_to_store(store, "g1", query_id, query_hash, staged, {"id": query_id, "build": build})

            earlier = {"id": "earlier", "name": "calm_turing"}
            for query_id in ("a", "b", "c"):
                keep(query_id, "h", earlier)
            keep("kept", "h", BUILD)
            root = Path(store) / "g1"

            # Another task is a step ahead throughout: what this one is about to
            # remove is gone, with the query's directory, and where this one
            # would remove an empty directory the other has begun a query.
            remove = shutil.rmtree

            def other_task_first(path, **kwargs):
                remove(path, **kwargs)
                query_dir = Path(path).parent
                if query_dir.name == "a":
                    query_dir.rmdir()
                elif query_dir.name == "b":
                    (query_dir / ".running-h2").mkdir()

            with mock.patch.object(gq.shutil, "rmtree", other_task_first):
                self.assertEqual(gq.forget_other_builds(store, "g1", BUILD), ["a", "b", "c"])
            self.assertEqual(sorted(p.name for p in root.iterdir()), ["b", "kept"])
            self.assertTrue((root / "b" / ".running-h2").is_dir(), "the query the other task began is its own")
            self.assertTrue(gq.in_store(store, "g1", "kept", "h"))

            # a result that goes between being listed and being read was the other task's to remove
            keep("d", "h", earlier)

            def gone_before_it_is_read(path, *args, **kwargs):
                if Path(path).parent.parent.name == "d":
                    remove(Path(path).parent)
                return open(path, *args, **kwargs)

            with mock.patch.object(gq, "open", gone_before_it_is_read, create=True):
                self.assertEqual(gq.forget_other_builds(store, "g1", BUILD), [])
            self.assertEqual(sorted(p.name for p in root.iterdir()), ["b", "kept"])


class TestTheRunnersNeo4j(unittest.TestCase):
    """What the runner does around its Neo4j: the conf it starts it with, and the copy of the store it runs it on."""

    @classmethod
    def setUpClass(cls):
        from importlib.machinery import SourceFileLoader
        from importlib.util import module_from_spec, spec_from_loader
        path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "run_queries.dockerpy")
        loader = SourceFileLoader("run_queries", path)
        cls.runner = module_from_spec(spec_from_loader("run_queries", loader))
        loader.exec_module(cls.runner)

    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.d = Path(self.dir.name)
        # a store, as far as these go: its conf, its logs, a file of the database
        self.store = self.d / "g1_neo4j"
        (self.store / "conf").mkdir(parents=True)
        (self.store / "logs").mkdir()
        (self.store / "data").mkdir()
        (self.store / "data" / "neostore").write_text("the database")
        (self.store / "logs" / "neo4j.log").write_text("started\n")
        (self.store / "conf" / "neo4j.conf").write_text(
            "# a comment\nserver.http.enabled=true\nserver.https.enabled=false\n"
            "#server.bolt.listen_address=:7687\nserver.databases.read_only=neo4j")
        (self.store / "conf" / "server-logs.xml").write_text("<Configuration/>")

    def test_the_conf_is_the_stores_with_the_runs_settings_in_place_of_its_own(self):
        conf = self.d / "conf"
        before = (self.store / "conf" / "neo4j.conf").read_text()
        for port in (17687, 17688):     # written again for each attempt to start
            self.runner.write_conf(self.store / "conf", conf, {
                "server.bolt.listen_address": f"127.0.0.1:{port}", "server.http.enabled": "false"})
        lines = (conf / "neo4j.conf").read_text().splitlines()
        self.assertEqual(lines, ["# a comment", "server.https.enabled=false", "#server.bolt.listen_address=:7687",
                                 "server.databases.read_only=neo4j",
                                 "server.bolt.listen_address=127.0.0.1:17688", "server.http.enabled=false"])
        # Neo4j refuses a conf with a setting twice
        names = [line.split("=")[0] for line in lines if not line.startswith("#")]
        self.assertEqual(len(names), len(set(names)))
        self.assertTrue((conf / "server-logs.xml").is_file(), "the rest of the conf directory comes with it")
        self.assertEqual((self.store / "conf" / "neo4j.conf").read_text(), before, "the store's conf is the store's")

    def test_a_port_found_free_can_be_listened_on(self):
        import socket
        port = self.runner.free_port()
        with socket.socket() as s:
            s.bind(("127.0.0.1", port))

    def test_the_copy_is_made_where_asked_and_removed_with_its_logs_kept(self):
        work = self.d / "ramdisk"
        logs = self.d / "neo4j_logs"
        copy = self.runner.WorkingCopy(str(self.store), "g1", str(work))
        self.assertEqual(Path(copy.home).parent.parent, work)
        self.assertEqual((Path(copy.home) / "data" / "neostore").read_text(), "the database")
        (Path(copy.home) / "logs" / "neo4j.log").write_text("started\nstopped\n")
        copy.remove(keep_logs_in=str(logs))
        self.assertEqual(os.listdir(work), [], "nothing is left where the copies are made")
        self.assertEqual((logs / "neo4j.log").read_text(), "started\nstopped\n")
        self.assertEqual((self.store / "logs" / "neo4j.log").read_text(), "started\n", "the store itself is as it was")

    def test_copies_are_apart_and_one_whose_run_is_gone_is_removed_by_the_next(self):
        work = self.d / "ramdisk"
        first = self.runner.WorkingCopy(str(self.store), "g1", str(work))
        second = self.runner.WorkingCopy(str(self.store), "g1", str(work))
        self.assertNotEqual(first.home, second.home)
        self.assertTrue(os.path.isdir(first.home), "a copy whose run is alive is left alone by a run that starts")
        # the first run is killed: its lock goes with it, its copy stays
        first.lock.close()
        third = self.runner.WorkingCopy(str(self.store), "g1", str(work))
        self.assertFalse(os.path.exists(first.dir))
        self.assertFalse(os.path.exists(first.dir + ".lock"))
        self.assertTrue(os.path.isdir(second.home))
        for copy in (second, third):
            copy.remove(keep_logs_in=str(self.d / "neo4j_logs"))
        self.assertEqual(os.listdir(work), [])

    def test_nothing_is_left_of_a_copy_that_could_not_be_made(self):
        work = self.d / "ramdisk"
        with self.assertRaises(subprocess.CalledProcessError):
            self.runner.WorkingCopy(str(self.d / "no_such_store"), "g1", str(work))
        self.assertEqual(os.listdir(work), [])

    def test_a_store_there_is_no_room_for_is_not_copied(self):
        work = self.d / "ramdisk"
        (self.store / "data" / "big").write_bytes(b"x" * 5000)
        room = collections.namedtuple("usage", "total used free")
        with mock.patch.object(self.runner.shutil, "disk_usage", return_value=room(10_000, 6_000, 4_000)):
            with self.assertRaises(SystemExit) as refused:
                self.runner.WorkingCopy(str(self.store), "g1", str(work))
        self.assertIn("no copy of the store can be made there", str(refused.exception))
        self.assertIn(str(work), str(refused.exception))
        self.assertEqual(os.listdir(work), [], "nothing was copied, and nothing is left")
        # with room for it, the same store is copied
        with mock.patch.object(self.runner.shutil, "disk_usage", return_value=room(10_000_000, 0, 10_000_000)):
            copy = self.runner.WorkingCopy(str(self.store), "g1", str(work))
        self.assertEqual((Path(copy.home) / "data" / "big").stat().st_size, 5000)
        copy.remove(keep_logs_in=None)

    def test_the_room_a_copy_takes_is_what_its_files_come_to_links_followed(self):
        (self.d / "elsewhere").mkdir()
        (self.d / "elsewhere" / "linked").write_bytes(b"y" * 300)
        tree = self.d / "tree"
        (tree / "sub").mkdir(parents=True)
        (tree / "a").write_bytes(b"x" * 100)
        (tree / "sub" / "b").write_bytes(b"x" * 20)
        os.symlink(self.d / "elsewhere", tree / "link")
        os.symlink(self.d / "nowhere", tree / "broken")
        self.assertEqual(self.runner.tree_bytes(str(tree)), 420)
        self.assertEqual(self.runner.tree_bytes(str(self.d / "no_such_store")), 0)

    def test_without_a_place_for_it_the_copy_is_in_the_working_directory(self):
        here = os.getcwd()
        os.chdir(self.d)
        self.addCleanup(os.chdir, here)
        (self.d / "grebi_neo4j_g1_left.lock").write_text("")       # not a directory copies are swept from
        copy = self.runner.WorkingCopy(str(self.store), "g1", "")
        self.assertEqual(Path(copy.home).parent.parent.resolve(), self.d.resolve())
        self.assertTrue((self.d / "grebi_neo4j_g1_left.lock").exists())
        copy.remove()
        self.assertTrue((self.d / "neo4j_logs" / "neo4j.log").is_file())


class TestRunnerAndStore(unittest.TestCase):
    """What the runner says of the store without running anything: the two steps either side of Neo4j."""

    RUNNER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "run_queries.dockerpy")

    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        d = Path(self.dir.name)
        self.templates, self.store, self.build = d / "templates", d / "store", d / "build.json"
        self.templates.mkdir()
        self.store.mkdir()
        self.build.write_text(json.dumps(BUILD))
        for query_id in ("genes", "drugs"):
            (self.templates / f"{query_id}.yaml").write_text(json.dumps(template()))   # JSON is YAML
        (self.templates / "elsewhere.yaml").write_text(json.dumps(template(graphs=["g2"])))

    def runner(self, *args):
        return subprocess.run([sys.executable, self.RUNNER, str(self.templates), "--store", str(self.store),
                               "--build", str(self.build), *args],
                              capture_output=True, text=True, env=dict(os.environ, GREBI_SUBGRAPH="g1"))

    def keep(self, query_id):
        query_hash = gm.query_hash(template(), "g1", query_id, BUILD["id"])
        staged = gq.staging_dir(self.store, "g1", query_id, query_hash)
        (staged / gq.RESULTS).write_text("{}\n")
        gq.commit_to_store(self.store, "g1", query_id, query_hash, staged,
                           gq.query_metadata(template(), "g1", query_id, BUILD, "MATCH ..."))
        return query_hash

    def test_what_the_store_lacks_is_what_is_to_run(self):
        self.assertEqual(self.runner("--missing").stdout, "drugs,genes\n")
        self.keep("genes")
        self.assertEqual(self.runner("--missing").stdout, "drugs\n")
        self.assertEqual(self.runner("--missing", "--only", "genes,elsewhere").stdout, "\n")
        self.keep("drugs")
        answer = self.runner("--missing")
        self.assertEqual((answer.returncode, answer.stdout), (0, "\n"))
        # an edited template is another query: the store lacks it
        (self.templates / "genes.yaml").write_text(json.dumps(template(
            cypher_return_fragment="RETURN DISTINCT disease { .id } AS disease, gene { .id, .name } AS gene")))
        self.assertEqual(self.runner("--missing").stdout, "genes\n")

    def test_the_manifest_is_read_from_the_store(self):
        out = Path(self.dir.name) / "out"
        refused = self.runner("--manifest-only", "--out", str(out))
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn("has no results of drugs, genes", refused.stderr)

        genes = self.keep("genes")
        made = self.runner("--manifest-only", "--only", "genes", "--out", str(out))
        self.assertEqual(made.returncode, 0, made.stderr)
        manifest = json.loads((out / "manifest.json").read_text())
        self.assertEqual([(q["id"], q["query_hash"], q["ran"]) for q in manifest], [("genes", genes, False)])
        self.assertEqual(manifest[0]["results"], str(self.store / "g1" / "genes" / genes / gq.RESULTS))
        self.assertTrue(os.path.isfile(manifest[0]["metadata"]))
        # the list a release publishes has every query the store holds, asked for or not
        self.keep("drugs")
        self.runner("--manifest-only", "--only", "genes", "--out", str(out))
        self.assertEqual([q["id"] for q in json.loads((out / "queries.json").read_text())], ["drugs", "genes"])

    def test_a_template_that_cannot_be_derived_stops_it_before_anything_runs(self):
        (self.templates / "broken.yaml").write_text(json.dumps(template(cypher_match_fragment="MATCH (gene)-[:assoc]->(disease)")))
        answer = self.runner("--missing")
        self.assertNotEqual(answer.returncode, 0)
        self.assertIn("broken", answer.stderr)
        self.assertEqual(answer.stdout, "")


class TestQueriesContents(unittest.TestCase):
    def test_an_archive_is_described_by_its_tables_hashes_and_its_templates_content(self):
        import queries_contents
        with tempfile.TemporaryDirectory() as d:
            (Path(d) / "tables").mkdir()
            (Path(d) / "query_templates" / "disease").mkdir(parents=True)
            (Path(d) / "tables" / "matq_g1_genes.json").write_text(json.dumps({"id": "genes", "query_hash": "h1"}))
            (Path(d) / "tables" / "matq_g1_genes.pgbin").write_text("rows")
            (Path(d) / "query_templates" / "disease" / "genes.yaml").write_text("title: Genes\n")
            first = queries_contents.contents(d)
            self.assertEqual(first["tables"], {"matq_g1_genes": "h1"})
            self.assertEqual(queries_contents.contents(d), first)

            # a table of another hash, an edited template, a template moved: each is another archive
            (Path(d) / "tables" / "matq_g1_genes.json").write_text(json.dumps({"id": "genes", "query_hash": "h2"}))
            self.assertEqual(queries_contents.contents(d)["tables"], {"matq_g1_genes": "h2"})
            (Path(d) / "query_templates" / "disease" / "genes.yaml").write_text("title: Genes of a disease\n")
            edited = queries_contents.contents(d)["templates"]
            self.assertNotEqual(edited, first["templates"])
            os.rename(Path(d) / "query_templates" / "disease" / "genes.yaml", Path(d) / "query_templates" / "genes.yaml")
            self.assertNotEqual(queries_contents.contents(d)["templates"], edited)


class TestAssembleQueries(unittest.TestCase):
    """What goes in queries.tar.xz after an update, and what leaves out/."""

    def setUp(self):
        import assemble_queries
        self.assemble = assemble_queries
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.out = Path(self.dir.name) / "out"
        (self.out / "query_tables").mkdir(parents=True)
        (self.out / "BUILD").write_text(json.dumps({"graphs": {"g1": BUILD, "g2": BUILD}}))

    def table(self, graph, query_id, query_hash, build=BUILD):
        d = self.out / "query_tables" / graph
        d.mkdir(exist_ok=True)
        name = f"matq_{graph}_{query_id}"
        (d / f"{name}.json").write_text(json.dumps({"id": query_id, "query_hash": query_hash, "build": build}))
        for suffix in ("pgbin", "columns", "indexes"):
            (d / f"{name}.{suffix}").write_text("")
        return name

    def names(self, files):
        return sorted({os.path.basename(f).rsplit(".", 1)[0] for f in files})

    def test_only_the_tables_the_database_holds_are_packed(self):
        self.table("g1", "same", "h1")
        self.table("g1", "edited", "h-old")               # the update made its new table; this is what out/ still has
        self.table("g1", "dropped", "h3")                 # the plan removes it
        self.table("g1", "long_gone", "h4")               # a template deleted two dataloads ago: no row in the database
        self.table("g1", "left_out", "h-old")             # changed, but the update is kept to other queries
        self.table("g1", "never_loaded", "h6")            # an update made it and failed before loading it
        self.table("g2", "theirs", "h7")                  # a graph the plan does not cover, of this build
        self.table("g2", "stale", "h8", build={"id": "earlier"})
        self.table("g3", "of_a_graph_no_longer_built", "h9")
        plan = {"graphs": {"g1": {"removed": ["dropped"],
                                  "loaded": {"same": "h1", "edited": "h-old", "dropped": "h3", "left_out": "h-old"}}},
                "to_remove": {"g1": ["dropped"]}}
        files = self.assemble.unchanged_tables(str(self.out), plan)
        self.assertEqual(self.names(files),
                         ["matq_g1_edited", "matq_g1_left_out", "matq_g1_same", "matq_g2_theirs"])
        self.assertEqual(len(files), 16, "the four files of each")

    def test_what_the_plan_removes_leaves_out(self):
        self.table("g1", "same", "h1")
        self.table("g1", "dropped", "h3")
        results = self.out / "query_results" / "g1"
        results.mkdir(parents=True)
        for query_id in ("same", "dropped"):
            for suffix in ("csv.gz", "parquet", "jsonl"):
                (results / f"{query_id}.{suffix}").write_text("")
        # queries.json is published as a link into a task directory
        (Path(self.dir.name) / "task.json").write_text(json.dumps([{"id": "same"}, {"id": "dropped"}]))
        os.symlink(Path(self.dir.name) / "task.json", results / "queries.json")
        plan = {"graphs": {"g1": {"removed": ["dropped"], "loaded": {"same": "h1", "dropped": "h3"}}},
                "to_remove": {"g1": ["dropped"], "g2": []}}

        removed = self.assemble.forget_removed(str(self.out), plan)
        self.assertEqual(len(removed), 6)
        self.assertEqual(sorted(os.listdir(self.out / "query_tables" / "g1")),
                         ["matq_g1_same.columns", "matq_g1_same.indexes", "matq_g1_same.json", "matq_g1_same.pgbin"])
        self.assertEqual(sorted(os.listdir(results)),
                         ["dropped.jsonl", "queries.json", "same.csv.gz", "same.jsonl", "same.parquet"])
        self.assertEqual(json.loads((results / "queries.json").read_text()), [{"id": "same"}])
        self.assertEqual(len(json.loads((Path(self.dir.name) / "task.json").read_text())), 2, "the task's file is left")

    def test_the_command_adds_what_the_update_did_not_make(self):
        self.table("g1", "same", "h1")
        self.table("g1", "edited", "h-old")
        tables = Path(self.dir.name) / "tables"
        tables.mkdir()
        (tables / "matq_g1_edited.json").write_text(json.dumps({"id": "edited", "query_hash": "h-new"}))
        plan = Path(self.dir.name) / "plan.json"
        plan.write_text(json.dumps({"graphs": {"g1": {"removed": [], "loaded": {"same": "h1", "edited": "h-old"}}},
                                    "to_remove": {"g1": []}}))
        self.assemble.main(["--out", str(self.out), "--plan", str(plan), "--tables", str(tables)])
        self.assertEqual(json.loads((tables / "matq_g1_edited.json").read_text())["query_hash"], "h-new")
        self.assertTrue((tables / "matq_g1_same.pgbin").is_symlink())
        # the other three files of the edited table are the new table's to bring, not the old one's
        self.assertFalse((tables / "matq_g1_edited.pgbin").exists())


class TestPlan(unittest.TestCase):
    wanted = {"same": "h1", "edited": "h2", "added": "h3"}
    loaded = {"same": "h1", "edited": "old", "dropped": "h4"}

    def test_new_changed_unchanged_and_removed(self):
        self.assertEqual(gq.plan(self.wanted, self.loaded),
                         {"new": ["added"], "changed": ["edited"], "unchanged": ["same"], "removed": ["dropped"]})

    def test_nothing_loaded_is_all_new_and_nothing_wanted_is_all_removed(self):
        self.assertEqual(gq.plan(self.wanted, {})["new"], ["added", "edited", "same"])
        self.assertEqual(gq.plan({}, self.loaded)["removed"], ["dropped", "edited", "same"])

    def test_a_subset_touches_only_what_it_names_and_removes_nothing(self):
        self.assertEqual(gq.plan(self.wanted, self.loaded, only=["edited", "same"]),
                         {"new": [], "changed": ["edited"], "unchanged": ["same"], "removed": []})
        with self.assertRaises(ValueError):
            gq.plan(self.wanted, self.loaded, only=["dropped"])


if __name__ == "__main__":
    unittest.main()
