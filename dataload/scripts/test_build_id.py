#!/usr/bin/env python3
"""Unit tests for the identity of a build."""

import json
import os
import subprocess
import sys
import tempfile
import unittest

import build_id

SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "build_id.py")


class TestBuildId(unittest.TestCase):
    def test_a_name_is_an_adjective_and_a_surname_and_the_same_for_the_same_id(self):
        name = build_id.build_name("5f1d2c9e7a314c559d0b0c3a3d7b9a10")
        self.assertRegex(name, r"^[a-z]+_[a-z]+$")
        self.assertEqual(name, build_id.build_name("5f1d2c9e7a314c559d0b0c3a3d7b9a10"))
        adjective, surname = name.split("_")
        self.assertIn(adjective, build_id.ADJECTIVES)
        self.assertIn(surname, build_id.NAMES)

    def test_ids_spread_over_the_names(self):
        names = {build_id.build_name(f"id-{i}") for i in range(500)}
        self.assertGreater(len(names), 400)
        self.assertEqual(len(set(build_id.ADJECTIVES)), len(build_id.ADJECTIVES))
        self.assertEqual(len(set(build_id.NAMES)), len(build_id.NAMES))

    def test_a_build_has_an_id_a_name_and_the_session_that_made_it(self):
        build = build_id.new_build(" abc ", " s1 ", created="2026-12-07T00:00:00Z")
        self.assertEqual(build, {"id": "abc", "name": build_id.build_name("abc"), "session_id": "s1",
                                 "created": "2026-12-07T00:00:00Z"})
        self.assertNotIn("session_id", build_id.new_build("abc"))
        with self.assertRaises(ValueError):
            build_id.new_build("  ")

    def test_builds_are_compared_by_id_not_by_name_or_session(self):
        a = {"id": "b1", "name": "x", "session_id": "s1"}
        self.assertTrue(build_id.same_build(a, {"id": "b1", "name": "y", "session_id": "s2"}))
        # a graph made again in the same session is another build
        self.assertFalse(build_id.same_build(a, {"id": "b2", "name": "x", "session_id": "s1"}))
        self.assertFalse(build_id.same_build(a, None))
        self.assertFalse(build_id.same_build({}, {}))
        self.assertEqual(build_id.describe(a), "x (b1)")
        self.assertEqual(build_id.describe(None), "no build")

    def test_the_command_writes_a_build_and_stamps_a_graphs_metadata(self):
        with tempfile.TemporaryDirectory() as d:
            build_file = os.path.join(d, "g1_build.json")
            subprocess.run([sys.executable, SCRIPT, "new", "--id", "b1", "--session-id", "s1", "-o", build_file], check=True)
            build = build_id.read_build(build_file)
            self.assertEqual((build["id"], build["session_id"]), ("b1", "s1"))

            metadata_file = os.path.join(d, "meta.json")
            with open(metadata_file, "w") as f:
                json.dump({"subgraph_name": "g1", "types": {}}, f)
            out = subprocess.run([sys.executable, SCRIPT, "stamp-metadata", build_file, metadata_file],
                                 check=True, capture_output=True, text=True).stdout
            stamped = json.loads(out)
            self.assertEqual(stamped["subgraph_name"], "g1")
            self.assertEqual(stamped["build"], build)

            with open(metadata_file, "w") as f:
                json.dump({"name": "no id"}, f)
            with self.assertRaises(ValueError):
                build_id.read_build(metadata_file)

    def test_a_release_says_the_build_of_each_of_its_graphs(self):
        with tempfile.TemporaryDirectory() as d:
            for graph, id_ in (("g2", "b2"), ("g1", "b1")):
                subprocess.run([sys.executable, SCRIPT, "new", "--id", id_, "-o", os.path.join(d, f"{graph}_build.json")],
                               check=True)
            release = os.path.join(d, "BUILD")
            subprocess.run([sys.executable, SCRIPT, "release", "-o", release,
                            os.path.join(d, "g2_build.json"), os.path.join(d, "g1_build.json")], check=True)
            with open(release) as f:
                self.assertEqual(list(json.load(f)["graphs"]), ["g1", "g2"])
            self.assertEqual(build_id.read_release_build(release, "g2")["id"], "b2")
            self.assertIsNone(build_id.read_release_build(release, "g3"))
            # a graph stamped later is added
            build_id.add_to_release(release, "g0", build_id.new_build("b0"))
            with open(release) as f:
                self.assertEqual(list(json.load(f)["graphs"]), ["g0", "g1", "g2"])
            fresh = os.path.join(d, "fresh", "BUILD")
            os.mkdir(os.path.dirname(fresh))
            build_id.add_to_release(fresh, "g1", build_id.new_build("b1"))
            self.assertEqual(build_id.read_release_build(fresh, "g1")["id"], "b1")
            with self.assertRaises(ValueError):
                build_id.release_builds([release])


if __name__ == "__main__":
    unittest.main()
