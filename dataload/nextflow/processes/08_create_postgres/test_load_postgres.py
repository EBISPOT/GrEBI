#!/usr/bin/env python3
"""
Tests of the queries half of the loader against a real PostgreSQL: the swap of
a table, a load that is interrupted, tables of another build, pruning, the
lock, and the stamping of a database loaded before builds had an identity.

They use the server the PG* environment variables point at when
GREBI_TEST_POSTGRES=true, and otherwise start one of their own if initdb is on
the PATH (as it is in the GrEBI image); without either they are skipped:

    docker run --rm -v "$PWD:$PWD" -w "$PWD/dataload/nextflow/processes/08_create_postgres" \\
        --entrypoint python3 ghcr.io/ebispot/grebi_combined:dev -m unittest test_load_postgres
"""

import json
import os
import shutil
import struct
import subprocess
import tempfile
import unittest
from pathlib import Path

import load_postgres as lp

# The session is the same: a graph made again in one Nextflow session is another build.
BUILD = {"id": "build-1", "name": "brave_lovelace", "session_id": "session-1"}
OTHER_BUILD = {"id": "build-2", "name": "calm_turing", "session_id": "session-1"}

_cluster = None


def setUpModule():
    global _cluster
    if os.environ.get("GREBI_TEST_POSTGRES") == "true":
        return
    if not shutil.which("initdb"):
        raise unittest.SkipTest("no PostgreSQL: set GREBI_TEST_POSTGRES=true and PG*, or run where initdb is")
    _cluster = tempfile.mkdtemp(prefix="grebi_pg_test_")
    data, sock = os.path.join(_cluster, "data"), os.path.join(_cluster, "sock")
    os.mkdir(sock)
    subprocess.run(["initdb", "--username=grebi", "--auth=trust", "--no-locale", "--encoding=UTF8", "-D", data],
                   check=True, capture_output=True)
    subprocess.run(["pg_ctl", "-D", data, "-l", os.path.join(_cluster, "log"), "-w", "start",
                    "-o", f"-p 54399 -k {sock} -c listen_addresses=''"], check=True, capture_output=True)
    os.environ.update(PGHOST=sock, PGPORT="54399", PGUSER="grebi", PGDATABASE="postgres")


def tearDownModule():
    if _cluster:
        subprocess.run(["pg_ctl", "-D", os.path.join(_cluster, "data"), "-m", "immediate", "stop"], capture_output=True)
        shutil.rmtree(_cluster, ignore_errors=True)


def sql(statement):
    lp.run_psql(statement)


def rows(query):
    return lp.psql_query(query)


def pgbin(path, table_rows):
    """A PGCOPY binary file of (row_number INT, thing_nid TEXT, thing_name TEXT, payload BYTEA) rows."""
    with open(path, "wb") as f:
        f.write(b"PGCOPY\n\377\r\n\0" + struct.pack(">ii", 0, 0))
        for number, nid, name in table_rows:
            f.write(struct.pack(">h", 4))
            f.write(struct.pack(">ii", 4, number))
            for text in (nid, name, "{}"):
                data = text.encode()
                f.write(struct.pack(">i", len(data)) + data)
        f.write(struct.pack(">h", -1))


def query_table(directory, graph, query_id, query_hash, table_rows, build=BUILD):
    """The four files of a query table, as the pipeline hands them to the loader."""
    table = f"matq_{graph}_{query_id}"
    entry = {"id": query_id, "subgraph": graph, "kind": "parameterised", "table": table,
             "columns": [{"column_id": "thing", "column_type": "GraphNodeId"}], "closure_key": "nid",
             "query_hash": query_hash, "build": build, "num_results": len(table_rows), "title": f"Title of {query_id}"}
    base = Path(directory) / table
    base.with_suffix(".json").write_text(json.dumps(entry))
    base.with_suffix(".columns").write_text('row_number INT NOT NULL\n"thing_nid" TEXT\n"thing_name" TEXT\npayload BYTEA NOT NULL\n')
    base.with_suffix(".indexes").write_text(
        f'CREATE INDEX "idx_{table}_row" ON "{table}" USING btree (row_number);\n'
        f'CREATE INDEX "idx_{table}_thing_nid" ON "{table}" USING btree ("thing_nid");\n')
    pgbin(base.with_suffix(".pgbin"), table_rows)
    return table


class LoaderTest(unittest.TestCase):
    """Each test has a database to itself, with graphs g1 and g2 of build build-1."""

    def setUp(self):
        for table in rows("select relname from pg_class where relkind = 'r' and pg_table_is_visible(oid) "
                          "and relnamespace = 'public'::regnamespace"):
            sql(f'DROP TABLE IF EXISTS "{table}" CASCADE;')
        sql("CREATE TABLE graph_metadata (graph TEXT PRIMARY KEY, metadata JSON NOT NULL,"
            " build_id TEXT, build_name TEXT, build_session TEXT, build_created TEXT);"
            "INSERT INTO graph_metadata VALUES ('g1', '{}', 'build-1', 'brave_lovelace', 'session-1', ''),"
            " ('g2', '{}', 'build-1', 'brave_lovelace', 'session-1', '');")
        self.dir = tempfile.mkdtemp(prefix="grebi_queries_")
        self.addCleanup(shutil.rmtree, self.dir, True)

    def names(self, table):
        return rows(f'select thing_name from "{table}" order by row_number')

    def loaded(self, graph="g1"):
        return {q: v["query_hash"] for q, v in lp.loaded_queries(graph).items()}

    def tables(self):
        return sorted(rows("select relname from pg_class where relkind = 'r' and relname like 'matq%'"))

    def indexes(self, table):
        return sorted(rows(f"select indexname from pg_indexes where tablename = '{table}'"))


class TestLoadQueries(LoaderTest):
    def test_tables_are_loaded_with_their_indexes_and_their_rows_of_graph_queries(self):
        query_table(self.dir, "g1", "genes", "h1", [(1, "n1", "BRCA1"), (2, "n2", "TP53")])
        query_table(self.dir, "g2", "genes", "h9", [(1, "n1", "Brca1")])
        result = lp.load_queries(self.dir)
        self.assertEqual(result, {"loaded": ["g1:genes", "g2:genes"], "unchanged": [], "removed": []})
        self.assertEqual(self.names("matq_g1_genes"), ["BRCA1", "TP53"])
        self.assertEqual(self.indexes("matq_g1_genes"), ["idx_matq_g1_genes_row", "idx_matq_g1_genes_thing_nid"])
        self.assertEqual(self.loaded("g1"), {"genes": "h1"})
        self.assertEqual(self.loaded("g2"), {"genes": "h9"})
        row = rows("select kind || '|' || table_name || '|' || build_id || '|' || num_rows || '|' ||"
                   " (entry->>'title') from graph_queries where graph = 'g1'")
        self.assertEqual(row, ["parameterised|matq_g1_genes|build-1|2|Title of genes"])
        # nothing temporary is left
        self.assertEqual(self.tables(), ["matq_g1_genes", "matq_g2_genes"])

    def test_a_table_already_loaded_is_left_alone(self):
        query_table(self.dir, "g1", "genes", "h1", [(1, "n1", "BRCA1")])
        lp.load_queries(self.dir)
        when = rows("select loaded_at from graph_queries")
        self.assertEqual(lp.load_queries(self.dir), {"loaded": [], "unchanged": ["g1:genes"], "removed": []})
        self.assertEqual(rows("select loaded_at from graph_queries"), when)
        # unless asked
        self.assertEqual(lp.load_queries(self.dir, force=True)["loaded"], ["g1:genes"])
        self.assertNotEqual(rows("select loaded_at from graph_queries"), when)

    def test_a_changed_query_takes_the_place_of_its_table(self):
        query_table(self.dir, "g1", "genes", "h1", [(1, "n1", "BRCA1")])
        query_table(self.dir, "g1", "drugs", "d1", [(1, "n7", "aspirin")])
        lp.load_queries(self.dir)

        query_table(self.dir, "g1", "genes", "h2", [(1, "n1", "BRCA1"), (2, "n2", "TP53"), (3, "n3", "EGFR")])
        result = lp.load_queries(self.dir)
        self.assertEqual(result, {"loaded": ["g1:genes"], "unchanged": ["g1:drugs"], "removed": []})
        self.assertEqual(self.names("matq_g1_genes"), ["BRCA1", "TP53", "EGFR"])
        self.assertEqual(self.loaded(), {"genes": "h2", "drugs": "d1"})
        self.assertEqual(rows("select num_rows from graph_queries where query_id = 'genes'"), ["3"])
        # the new table's indexes have the names the old one's had
        self.assertEqual(self.indexes("matq_g1_genes"), ["idx_matq_g1_genes_row", "idx_matq_g1_genes_thing_nid"])
        self.assertEqual(self.tables(), ["matq_g1_drugs", "matq_g1_genes"])

    def test_an_interrupted_load_leaves_the_old_table_serving_and_the_next_load_cleans_up(self):
        query_table(self.dir, "g1", "genes", "h1", [(1, "n1", "BRCA1")])
        lp.load_queries(self.dir)

        # the new table is copied in, and then an index cannot be built
        table = query_table(self.dir, "g1", "genes", "h2", [(1, "n1", "BRCA1"), (2, "n2", "TP53")])
        Path(self.dir, table + ".indexes").write_text(
            f'CREATE INDEX "idx_{table}_row" ON "{table}" USING btree (no_such_column);\n')
        with self.assertRaises(RuntimeError):
            lp.load_queries(self.dir)
        self.assertEqual(self.names("matq_g1_genes"), ["BRCA1"], "the old table is untouched")
        self.assertEqual(self.loaded(), {"genes": "h1"})
        self.assertEqual(self.indexes("matq_g1_genes"), ["idx_matq_g1_genes_row", "idx_matq_g1_genes_thing_nid"])
        self.assertIn(lp.temporary_name(table, "g1"), self.tables(), "what the failed load built is still there")

        # the load is run again, whole
        query_table(self.dir, "g1", "genes", "h2", [(1, "n1", "BRCA1"), (2, "n2", "TP53")])
        lp.load_queries(self.dir)
        self.assertEqual(self.names("matq_g1_genes"), ["BRCA1", "TP53"])
        self.assertEqual(self.loaded(), {"genes": "h2"})
        self.assertEqual(self.tables(), ["matq_g1_genes"])

    def test_what_an_interrupted_load_left_goes_with_the_next_load_of_the_graph_whatever_it_loads(self):
        # a load of traits died, and traits is never loaded again; a load of g2 is running meanwhile
        left = lp.temporary_name("matq_g1_traits", "g1")
        of_g2 = lp.temporary_name("matq_g2_genes", "g2")
        sql(f'CREATE TABLE "{left}" (x int); CREATE TABLE "{of_g2}" (x int);')
        query_table(self.dir, "g1", "genes", "h1", [(1, "n1", "BRCA1")])
        lp.load_queries(self.dir)
        self.assertEqual(self.tables(), ["matq_g1_genes", of_g2], "g1's is dropped, g2's is another load's business")

    def test_tables_of_another_build_are_refused_and_nothing_is_touched(self):
        query_table(self.dir, "g1", "genes", "h1", [(1, "n1", "BRCA1")])
        lp.load_queries(self.dir)

        query_table(self.dir, "g1", "drugs", "d1", [(1, "n7", "aspirin")])                       # of this build
        query_table(self.dir, "g1", "genes", "h2", [(1, "nX", "another node")], OTHER_BUILD)   # and one that is not
        with self.assertRaises(lp.LoadError) as refused:
            lp.load_queries(self.dir)
        self.assertIn("matq_g1_genes is of build calm_turing (build-2)", str(refused.exception))
        self.assertIn("of build build-1", str(refused.exception))
        self.assertEqual(self.tables(), ["matq_g1_genes"], "not even the table of the right build was loaded")
        self.assertEqual(self.names("matq_g1_genes"), ["BRCA1"])

    def test_a_graph_without_a_build_or_without_a_base_takes_no_query_tables(self):
        sql("UPDATE graph_metadata SET build_id = NULL WHERE graph = 'g2';")
        query_table(self.dir, "g2", "genes", "h1", [(1, "n1", "x")])
        with self.assertRaises(lp.LoadError) as refused:
            lp.load_queries(self.dir)
        self.assertIn("stamp it first", str(refused.exception))

        other = tempfile.mkdtemp(prefix="grebi_queries_")
        self.addCleanup(shutil.rmtree, other, True)
        query_table(other, "g3", "genes", "h1", [(1, "n1", "x")])
        with self.assertRaises(lp.LoadError) as refused:
            lp.load_queries(other)
        self.assertIn("has no graph g3", str(refused.exception))

    def test_files_that_are_not_a_whole_query_table_are_refused(self):
        table = query_table(self.dir, "g1", "genes", "h1", [(1, "n1", "x")])
        os.remove(os.path.join(self.dir, table + ".indexes"))
        with self.assertRaises(lp.LoadError):
            lp.load_queries(self.dir)
        query_table(self.dir, "g1", "genes", "h1", [(1, "n1", "x")])
        entry = json.loads(Path(self.dir, table + ".json").read_text())
        del entry["build"]
        Path(self.dir, table + ".json").write_text(json.dumps(entry))
        with self.assertRaises(lp.LoadError) as refused:
            lp.load_queries(self.dir)
        self.assertIn("which build", str(refused.exception))

    def test_pruning_drops_what_was_not_given_and_removal_what_is_named(self):
        for query_id in ("genes", "drugs", "traits"):
            query_table(self.dir, "g1", query_id, "h1", [(1, "n1", query_id)])
        query_table(self.dir, "g2", "genes", "h1", [(1, "n1", "x")])
        lp.load_queries(self.dir)
        sql('CREATE TABLE "matq_g1_left_behind" (x int); CREATE TABLE "materialised_queries_g1" (x int);')

        # a named removal touches that query alone
        nothing = tempfile.mkdtemp(prefix="grebi_queries_")
        self.addCleanup(shutil.rmtree, nothing, True)
        result = lp.load_queries(nothing, remove={"g1": ["traits", "never_loaded"]})
        self.assertEqual(result["removed"], ["g1:traits", "g1:never_loaded"])
        self.assertEqual(sorted(self.loaded()), ["drugs", "genes"])
        self.assertIn("matq_g1_left_behind", self.tables())

        # a dataload brings every table of its graphs: the rest go, strays too; other graphs are not its business
        only_genes = tempfile.mkdtemp(prefix="grebi_queries_")
        self.addCleanup(shutil.rmtree, only_genes, True)
        query_table(only_genes, "g1", "genes", "h1", [(1, "n1", "genes")])
        result = lp.load_queries(only_genes, prune=True)
        self.assertEqual(result, {"loaded": [], "unchanged": ["g1:genes"], "removed": ["g1:drugs"]})
        self.assertEqual(self.tables(), ["matq_g1_genes", "matq_g2_genes"])
        self.assertEqual(rows("select count(*) from pg_class where relname = 'materialised_queries_g1'"), ["0"])
        self.assertEqual(self.loaded("g2"), {"genes": "h1"})

    def test_a_directory_loaded_before_is_left_alone_until_it_changes(self):
        # a stack loads its queries/ when it starts
        query_table(self.dir, "g1", "genes", "h1", [(1, "n1", "BRCA1")])
        query_table(self.dir, "g1", "drugs", "d1", [(1, "n7", "aspirin")])
        self.assertEqual(lp.load_queries(self.dir, prune=True, if_changed=True)["loaded"], ["g1:drugs", "g1:genes"])

        # an update of the queries then changes the database, not the directory
        update = tempfile.mkdtemp(prefix="grebi_queries_")
        self.addCleanup(shutil.rmtree, update, True)
        query_table(update, "g1", "genes", "h2", [(1, "n1", "BRCA1"), (2, "n2", "TP53")])
        query_table(update, "g1", "traits", "t1", [(1, "n9", "height")])
        lp.load_queries(update, remove={"g1": ["drugs"]})
        self.assertEqual(self.loaded(), {"genes": "h2", "traits": "t1"})

        # the stack starts again: what the update loaded stays
        result = lp.load_queries(self.dir, prune=True, if_changed=True)
        self.assertEqual(result, {"loaded": [], "unchanged": ["g1:drugs", "g1:genes"], "removed": []})
        self.assertEqual(self.loaded(), {"genes": "h2", "traits": "t1"})
        self.assertEqual(self.names("matq_g1_genes"), ["BRCA1", "TP53"])

        # a newer queries/ unpacked in its place is loaded, and is then what the database holds
        query_table(self.dir, "g1", "genes", "h3", [(1, "n1", "BRCA1")])
        for f in Path(self.dir).glob("matq_g1_drugs.*"):
            f.unlink()
        result = lp.load_queries(self.dir, prune=True, if_changed=True)
        self.assertEqual(result, {"loaded": ["g1:genes"], "unchanged": [], "removed": ["g1:traits"]})
        self.assertEqual(self.loaded(), {"genes": "h3"})
        self.assertEqual(self.tables(), ["matq_g1_genes"])

    def test_two_loads_of_one_graph_are_kept_apart(self):
        query_table(self.dir, "g1", "genes", "h1", [(1, "n1", "x")])
        with lp.GraphLock("g1"):
            with self.assertRaises(lp.LoadError) as refused:
                lp.load_queries(self.dir)
            self.assertIn("another load of the queries of g1 is running", str(refused.exception))
            # another graph is free
            other = tempfile.mkdtemp(prefix="grebi_queries_")
            self.addCleanup(shutil.rmtree, other, True)
            query_table(other, "g2", "genes", "h1", [(1, "n1", "x")])
            self.assertEqual(lp.load_queries(other)["loaded"], ["g2:genes"])
        self.assertEqual(lp.load_queries(self.dir)["loaded"], ["g1:genes"])

    def test_a_long_table_name_gets_a_temporary_name_that_fits(self):
        graph = "ebi_monarch_xspecies"
        name = lp.temporary_name("matq_ebi_monarch_xspecies_gwas_studies_by_drugs_indica_3b13fc13", graph)
        self.assertLessEqual(len(name + "_i12"), 63)
        self.assertEqual(name, lp.temporary_name("matq_ebi_monarch_xspecies_gwas_studies_by_drugs_indica_3b13fc13", graph))
        self.assertNotEqual(name, lp.temporary_name("matq_ebi_monarch_xspecies_gwas_studies_by_drugs_indica_ffffffff", graph))
        # no graph's query tables are named so, whatever the graph is called
        self.assertFalse(name.startswith("matq_"))

    def test_a_graph_whose_name_begins_anothers_keeps_its_tables_apart(self):
        # ebi_monarch and ebi_monarch_xspecies: matq_g1_x_genes is the table of genes in g1_x
        sql("INSERT INTO graph_metadata VALUES ('g1_x', '{}', 'build-1', 'brave_lovelace', 'session-1', '');")
        query_table(self.dir, "g1", "genes", "h1", [(1, "n1", "of g1")])
        query_table(self.dir, "g1_x", "genes", "h1", [(1, "n1", "of g1_x")])
        query_table(self.dir, "g1_x", "drugs", "h1", [(1, "n7", "aspirin")])
        lp.load_queries(self.dir)
        # one not in graph_queries, from before queries had rows: its name fits both graphs, and it is the longer one's
        sql('CREATE TABLE "matq_g1_x_old" (x int);')

        self.assertEqual(lp.list_query_tables("g1"), ["matq_g1_genes"])
        self.assertEqual(sorted(lp.list_query_tables("g1_x")), ["matq_g1_x_drugs", "matq_g1_x_genes", "matq_g1_x_old"])

        # a load that brings g1 alone and prunes it leaves g1_x whole
        only_g1 = tempfile.mkdtemp(prefix="grebi_queries_")
        self.addCleanup(shutil.rmtree, only_g1, True)
        query_table(only_g1, "g1", "genes", "h1", [(1, "n1", "of g1")])
        lp.load_queries(only_g1, prune=True)
        self.assertEqual(self.tables(), ["matq_g1_genes", "matq_g1_x_drugs", "matq_g1_x_genes", "matq_g1_x_old"])
        self.assertEqual(self.names("matq_g1_x_genes"), ["of g1_x"])

    def test_a_graph_named_for_pruning_loses_its_queries_even_if_none_is_given(self):
        query_table(self.dir, "g1", "genes", "h1", [(1, "n1", "x")])
        query_table(self.dir, "g2", "genes", "h1", [(1, "n1", "y")])
        lp.load_queries(self.dir)
        # g2's last materialised template is gone: the dataload brings tables of g1 only
        for f in Path(self.dir).glob("matq_g2_*"):
            f.unlink()
        self.assertEqual(lp.load_queries(self.dir, prune=True)["removed"], [], "g2 has no table given, so it is not looked at")
        result = lp.load_queries(self.dir, prune=True, prune_graphs=["g1", "g2"])
        self.assertEqual(result, {"loaded": [], "unchanged": ["g1:genes"], "removed": ["g2:genes"]})
        self.assertEqual(self.tables(), ["matq_g1_genes"])
        # with no table at all
        nothing = tempfile.mkdtemp(prefix="grebi_queries_")
        self.addCleanup(shutil.rmtree, nothing, True)
        self.assertEqual(lp.load_queries(nothing, prune=True, prune_graphs=["g1"])["removed"], ["g1:genes"])
        self.assertEqual(self.tables(), [])


class TestStamp(LoaderTest):
    def setUp(self):
        super().setUp()
        # a database as it was loaded before builds had an identity: no build
        # columns, the query entries in lists inside the metadata document
        metadata = {
            "subgraph_name": "g1",
            "materialised_templates": [{"id": "genes", "table": "matq_g1_genes", "kind": "parameterised", "mode": "full",
                                        "columns": [{"column_id": "thing", "column_type": "GraphNodeId"}], "closure_key": "nid"},
                                       {"id": "drugs", "table": "matq_g1_drugs", "kind": "parameterised"}],
            "materialised_queries": [{"id": "all_things", "table": "matq_g1_all_things", "num_results": 7, "title": "All"}],
        }
        sql("DROP TABLE graph_metadata; CREATE TABLE graph_metadata (graph TEXT PRIMARY KEY, metadata JSON NOT NULL);"
            f"INSERT INTO graph_metadata VALUES ('g1', {lp.sql_literal(json.dumps(metadata))});")
        for table in ("matq_g1_genes", "matq_g1_drugs", "matq_g1_all_things"):
            sql(f'CREATE TABLE "{table}" (row_number INT NOT NULL, "thing_nid" TEXT, "thing_name" TEXT, payload BYTEA NOT NULL);')

    def test_a_stamped_graph_has_a_build_and_its_queries_in_rows(self):
        self.assertEqual(lp.graph_builds(), {"g1": None})
        query_table(self.dir, "g1", "genes", "h1", [(1, "n1", "x")])
        with self.assertRaises(lp.LoadError):
            lp.load_queries(self.dir)

        lp.stamp("g1", BUILD, {"genes": "h1"})
        self.assertEqual(lp.graph_builds(), {"g1": "build-1"})
        self.assertEqual(self.loaded(), {"genes": "h1", "drugs": "legacy", "all_things": "legacy"})
        self.assertEqual(rows("select kind || '|' || coalesce(num_rows::text, '-') || '|' || (entry->'build'->>'id')"
                              " from graph_queries where query_id = 'all_things'"), ["standalone|7|build-1"])
        self.assertEqual(rows("select build_id || '|' || build_name || '|' || build_session from graph_metadata"),
                         ["build-1|brave_lovelace|session-1"])
        # stamping again changes nothing; another build is refused
        lp.stamp("g1", BUILD, {"genes": "h1", "drugs": "d1"})
        self.assertEqual(self.loaded()["drugs"], "legacy")
        with self.assertRaises(lp.LoadError):
            lp.stamp("g1", OTHER_BUILD)
        with self.assertRaises(lp.LoadError):
            lp.stamp("nope", BUILD)

        # and now it takes query tables of its build: the one with its hash is left, a legacy one is replaced
        query_table(self.dir, "g1", "drugs", "d1", [(1, "n7", "aspirin")])
        result = lp.load_queries(self.dir)
        self.assertEqual(result, {"loaded": ["g1:drugs"], "unchanged": ["g1:genes"], "removed": []})
        self.assertEqual(self.names("matq_g1_drugs"), ["aspirin"])


if __name__ == "__main__":
    unittest.main()
