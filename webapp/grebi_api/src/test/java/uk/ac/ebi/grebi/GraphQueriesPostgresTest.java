package uk.ac.ebi.grebi;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import uk.ac.ebi.grebi.db.GrebiPostgresClient;
import uk.ac.ebi.grebi.repo.GrebiMetadataRepo;

import java.sql.Connection;
import java.sql.Statement;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The API against a database as the loader leaves it: graph_metadata with the
 * build of each graph beside its document, and graph_queries, which a load of
 * queries changes while the API is up. Skipped unless GREBI_TEST_POSTGRES=true
 * (see MaterialisedClosureServingTest).
 *
 * It replaces graph_metadata and graph_queries in the database it is given.
 */
class GraphQueriesPostgresTest {

    static GrebiPostgresClient pg;

    static boolean enabled() {
        return "true".equalsIgnoreCase(System.getenv("GREBI_TEST_POSTGRES"));
    }

    static void sql(String... statements) throws Exception {
        try (Connection conn = pg.getConnection(); Statement st = conn.createStatement()) {
            for (String statement : statements) {
                st.execute(statement);
            }
        }
    }

    static String row(String graph, String id, String kind, String hash) {
        String entry = "{\"id\":\"" + id + "\",\"subgraph\":\"" + graph + "\",\"table\":\"matq_" + graph + "_" + id + "\","
                + "\"mode\":\"full\",\"closure_key\":\"nid\",\"columns\":[{\"column_id\":\"x\",\"column_type\":\"GraphNodeId\"}],"
                + "\"params\":[{\"param_id\":\"x_id\",\"filters_column\":\"x\",\"closure\":\"descendants\",\"param_type\":\"SourceId\"}],"
                + "\"num_results\":3,\"build\":{\"id\":\"b1\",\"name\":\"brave_lovelace\"}}";
        return "INSERT INTO graph_queries (graph, query_id, kind, table_name, query_hash, build_id, num_rows, entry) VALUES ('"
                + graph + "', '" + id + "', '" + kind + "', 'matq_" + graph + "_" + id + "', '" + hash + "', 'b1', 3, '" + entry + "')"
                + " ON CONFLICT (graph, query_id) DO UPDATE SET query_hash = EXCLUDED.query_hash, entry = EXCLUDED.entry";
    }

    @BeforeAll
    static void setup() throws Exception {
        assumeTrue(enabled(), "GREBI_TEST_POSTGRES not set; skipping Postgres integration test");
        pg = new GrebiPostgresClient();
        sql("DROP TABLE IF EXISTS graph_queries", "DROP TABLE IF EXISTS graph_metadata",
            // as load_postgres.py creates them
            "CREATE TABLE graph_metadata (graph TEXT PRIMARY KEY, metadata JSON NOT NULL, build_id TEXT, build_name TEXT, build_session TEXT, build_created TEXT)",
            "CREATE TABLE graph_queries (graph TEXT NOT NULL, query_id TEXT NOT NULL, kind TEXT NOT NULL, table_name TEXT NOT NULL,"
                + " query_hash TEXT NOT NULL, build_id TEXT NOT NULL, num_rows BIGINT, entry JSON NOT NULL,"
                + " loaded_at TIMESTAMPTZ NOT NULL DEFAULT now(), PRIMARY KEY (graph, query_id))",
            "INSERT INTO graph_metadata VALUES ('gq1', '{\"types\":{},\"build\":{\"id\":\"b1\",\"name\":\"brave_lovelace\",\"session_id\":\"s1\"}}', 'b1', 'brave_lovelace', 's1', '2026-12-07T00:00:00Z')",
            // loaded before builds had an identity, and stamped since: the build is beside the document only
            "INSERT INTO graph_metadata VALUES ('gq2', '{\"types\":{},\"materialised_templates\":[{\"id\":\"in_document\"}]}', 'b2', 'calm_turing', NULL, NULL)",
            // loaded before, and never stamped
            "INSERT INTO graph_metadata VALUES ('gq3', '{\"materialised_templates\":[{\"id\":\"old\",\"table\":\"matq_gq3_old\",\"columns\":[{\"column_id\":\"x\",\"column_type\":\"string\"}]}]}', NULL, NULL, NULL, NULL)");
    }

    @Test
    void aTableLoadedWhileTheApiIsUpIsServedAfterTheNextRead() throws Exception {
        assumeTrue(enabled());
        sql("DELETE FROM graph_queries", row("gq1", "genes", "parameterised", "h1"));
        var repo = new GrebiMetadataRepo(pg);
        var changes = new AtomicInteger();
        repo.addChangeListener(changes::incrementAndGet);

        assertNotNull(GrebiApi.findMaterialisedBuild(repo, "gq1", "materialised_templates", "genes"));
        assertNull(GrebiApi.findMaterialisedBuild(repo, "gq1", "materialised_templates", "traits"));
        assertEquals("b1", repo.getMetadata("gq1").get("build").getAsJsonObject().get("id").getAsString());

        // the loader swaps a new table in and upserts its row
        sql(row("gq1", "traits", "parameterised", "h2"), row("gq1", "all_things", "standalone", "h3"));
        assertNull(GrebiApi.findMaterialisedBuild(repo, "gq1", "materialised_templates", "traits"), "not before the API reads again");
        assertTrue(repo.refreshQueries());
        var traits = GrebiApi.findMaterialisedBuild(repo, "gq1", "materialised_templates", "traits");
        assertEquals("matq_gq1_traits", traits.table);
        assertTrue(traits.usesNodeIdClosure());
        assertNotNull(GrebiApi.findMaterialisedBuild(repo, "gq1", "materialised_queries", "all_things"));
        assertEquals(1, changes.get());

        // a replaced table has the same entry and another hash: it is a change all the same (its rows are counted again)
        sql(row("gq1", "traits", "parameterised", "h2-again"));
        assertTrue(repo.refreshQueries());
        assertEquals(2, changes.get());
        assertFalse(repo.refreshQueries());

        // a query is removed
        sql("DELETE FROM graph_queries WHERE query_id = 'genes'");
        assertTrue(repo.refreshQueries());
        assertNull(GrebiApi.findMaterialisedBuild(repo, "gq1", "materialised_templates", "genes"));
    }

    @Test
    void buildsAreReadFromBesideTheDocumentsAndOlderGraphsKeepTheirLists() throws Exception {
        assumeTrue(enabled());
        sql("DELETE FROM graph_queries", row("gq2", "in_rows", "parameterised", "legacy"));
        var repo = new GrebiMetadataRepo(pg);
        // stamped: its build is known, so its rows are the truth
        var stamped = repo.getMetadata("gq2").get("build").getAsJsonObject();
        assertEquals("b2", stamped.get("id").getAsString());
        assertEquals("calm_turing", stamped.get("name").getAsString());
        assertFalse(stamped.has("session_id"), "the session that made it is not known");
        assertNotNull(GrebiApi.findMaterialisedBuild(repo, "gq2", "materialised_templates", "in_rows"));
        assertNull(GrebiApi.findMaterialisedBuild(repo, "gq2", "materialised_templates", "in_document"));
        // never stamped: served from its document
        assertFalse(repo.getMetadata("gq3").containsKey("build"));
        assertNotNull(GrebiApi.findMaterialisedBuild(repo, "gq3", "materialised_templates", "old"));
    }

    @Test
    void aDatabaseFromBeforeAnyOfThisIsServedAsItWas() throws Exception {
        assumeTrue(enabled());
        sql("DROP TABLE graph_queries", "ALTER TABLE graph_metadata RENAME TO graph_metadata_new",
            "CREATE TABLE graph_metadata AS SELECT graph, metadata FROM graph_metadata_new WHERE graph = 'gq3'");
        try {
            assertNull(pg.getGraphQueries());
            assertEquals(java.util.Map.of(), pg.getGraphBuilds());
            var repo = new GrebiMetadataRepo(pg);
            assertNotNull(GrebiApi.findMaterialisedBuild(repo, "gq3", "materialised_templates", "old"));
            assertFalse(repo.refreshQueries());
        } finally {
            sql("DROP TABLE graph_metadata", "ALTER TABLE graph_metadata_new RENAME TO graph_metadata",
                "CREATE TABLE graph_queries (graph TEXT NOT NULL, query_id TEXT NOT NULL, kind TEXT NOT NULL, table_name TEXT NOT NULL,"
                    + " query_hash TEXT NOT NULL, build_id TEXT NOT NULL, num_rows BIGINT, entry JSON NOT NULL,"
                    + " loaded_at TIMESTAMPTZ NOT NULL DEFAULT now(), PRIMARY KEY (graph, query_id))");
        }
    }
}
