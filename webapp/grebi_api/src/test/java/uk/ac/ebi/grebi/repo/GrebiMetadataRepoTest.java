package uk.ac.ebi.grebi.repo;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.junit.jupiter.api.Test;
import uk.ac.ebi.grebi.db.GrebiPostgresClient;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Where the materialised queries of a graph come from: its rows of graph_queries, or the lists of an older document. */
class GrebiMetadataRepoTest {

    static final String BUILD = "{\"id\": \"b1\", \"name\": \"brave_lovelace\", \"session_id\": \"s1\"}";

    static JsonObject json(String text) {
        return JsonParser.parseString(text).getAsJsonObject();
    }

    /** A row of graph_queries as the client hands it over: the query's entry with the kind and hash of its row. */
    static JsonObject template(String id, String hash) {
        return json("{\"id\": \"" + id + "\", \"subgraph\": \"g1\", \"title\": \"T\", \"description\": \"d\", \"mode\": \"full\","
                + "\"params\": [{\"param_id\": \"x_id\", \"filters_column\": \"x\", \"closure\": \"descendants\"}],"
                + "\"table\": \"matq_g1_" + id + "\", \"columns\": [{\"column_id\": \"x\", \"column_type\": \"GraphNodeId\"}],"
                + "\"closure_key\": \"nid\", \"num_results\": 12, \"time\": 3.5, \"build\": " + BUILD + ","
                + "\"kind\": \"parameterised\", \"query_hash\": \"" + hash + "\"}");
    }

    static JsonObject standalone(String id, String hash) {
        return json("{\"id\": \"" + id + "\", \"subgraph\": \"g1\", \"title\": \"All\", \"table\": \"matq_g1_" + id + "\","
                + "\"columns\": [], \"num_results\": 7, \"cypher_query\": \"RETURN 1\", \"build\": " + BUILD + ","
                + "\"kind\": \"standalone\", \"query_hash\": \"" + hash + "\"}");
    }

    static GrebiPostgresClient client(Map<String, String> documents) {
        var client = mock(GrebiPostgresClient.class);
        Map<String, JsonElement> parsed = new LinkedHashMap<>();
        documents.forEach((graph, document) -> parsed.put(graph, JsonParser.parseString(document)));
        when(client.getGraphMetadata()).thenReturn(parsed);
        when(client.getGraphBuilds()).thenReturn(Map.of());
        return client;
    }

    static List<String> ids(GrebiMetadataRepo repo, String graph, String list) {
        var out = new ArrayList<String>();
        for (var entry : repo.getMetadata(graph).get(list).getAsJsonArray()) {
            out.add(entry.getAsJsonObject().get("id").getAsString());
        }
        return out;
    }

    @Test
    void theQueriesOfAGraphAreItsRowsOfGraphQueries() {
        var client = client(Map.of("g1", "{\"types\": {}, \"build\": " + BUILD + "}"));
        Map<String, List<JsonObject>> rows = new LinkedHashMap<>();
        rows.put("g1", List.of(standalone("all_things", "h0"), template("genes", "h1"), template("traits", "h2")));
        when(client.getGraphQueries()).thenReturn(rows);

        var repo = new GrebiMetadataRepo(client);
        assertEquals(List.of("genes", "traits"), ids(repo, "g1", "materialised_templates"));
        assertEquals(List.of("all_things"), ids(repo, "g1", "materialised_queries"));
        assertTrue(repo.getMetadata("g1").containsKey("types"), "the rest of the document is as it was");

        // a template's entry is what the API routes and filters by, nothing of the run or of the loader
        var genes = repo.getMetadata("g1").get("materialised_templates").getAsJsonArray().get(0).getAsJsonObject();
        assertEquals(java.util.Set.of("id", "subgraph", "title", "kind", "mode", "params", "table", "columns", "closure_key"), genes.keySet());
        assertEquals("parameterised", genes.get("kind").getAsString());
        // a standalone query's entry is its metadata, as the tables page shows it
        var all = repo.getMetadata("g1").get("materialised_queries").getAsJsonArray().get(0).getAsJsonObject();
        assertEquals(java.util.Set.of("id", "subgraph", "title", "table", "columns", "num_results", "cypher_query"), all.keySet());
    }

    @Test
    void aGraphOfABuildWithoutRowsHasNoQueriesYet() {
        var client = client(Map.of("g1", "{\"build\": " + BUILD + ", \"materialised_templates\": [{\"id\": \"stale\"}]}"));
        when(client.getGraphQueries()).thenReturn(new LinkedHashMap<>());
        var repo = new GrebiMetadataRepo(client);
        assertEquals(List.of(), ids(repo, "g1", "materialised_templates"), "the rows are the whole truth, not what a document says");
        assertEquals(List.of(), ids(repo, "g1", "materialised_queries"));
    }

    @Test
    void aDatabaseLoadedBeforeQueriesHadRowsServesTheListsOfItsDocuments() {
        var documents = new LinkedHashMap<String, String>();
        documents.put("g1", "{\"materialised_templates\": [{\"id\": \"old_genes\", \"table\": \"matq_g1_old_genes\"}], \"materialised_queries\": []}");
        var client = client(documents);
        when(client.getGraphQueries()).thenReturn(null);   // no such table
        var repo = new GrebiMetadataRepo(client);
        assertEquals(List.of("old_genes"), ids(repo, "g1", "materialised_templates"));

        // the table exists, for another graph's sake, but this graph says nothing of its build
        Map<String, List<JsonObject>> rows = new LinkedHashMap<>();
        rows.put("g2", List.of(template("genes", "h1")));
        when(client.getGraphQueries()).thenReturn(rows);
        repo.refreshQueries();
        assertEquals(List.of("old_genes"), ids(repo, "g1", "materialised_templates"));
    }

    @Test
    void aStampedGraphSaysWhichBuildItIsOfFromBesideItsDocument() {
        var client = client(Map.of("g1", "{\"materialised_templates\": [{\"id\": \"in_document\"}]}"));
        when(client.getGraphBuilds()).thenReturn(Map.of("g1", json(BUILD)));
        Map<String, List<JsonObject>> rows = new LinkedHashMap<>();
        rows.put("g1", List.of(template("in_rows", "legacy")));
        when(client.getGraphQueries()).thenReturn(rows);
        var repo = new GrebiMetadataRepo(client);
        assertEquals("b1", repo.getMetadata("g1").get("build").getAsJsonObject().get("id").getAsString());
        assertEquals(List.of("in_rows"), ids(repo, "g1", "materialised_templates"));
    }

    @Test
    void aLoadOfQueriesIsSeenAtTheNextReadAndWhatDependsOnThemIsTold() {
        var client = client(Map.of("g1", "{\"build\": " + BUILD + "}"));
        Map<String, List<JsonObject>> rows = new LinkedHashMap<>();
        rows.put("g1", List.of(template("genes", "h1")));
        when(client.getGraphQueries()).thenReturn(rows);
        var repo = new GrebiMetadataRepo(client);
        var changes = new AtomicInteger();
        repo.addChangeListener(changes::incrementAndGet);
        var before = repo.getMetadata("g1");

        // nothing new: nothing is rebuilt and nobody is told
        assertFalse(repo.refreshQueries());
        assertSame(before, repo.getMetadata("g1"));
        assertEquals(0, changes.get());

        // a table is added, and one is replaced (same entry, another hash)
        Map<String, List<JsonObject>> more = new LinkedHashMap<>();
        more.put("g1", List.of(template("genes", "h1-again"), template("traits", "h2")));
        when(client.getGraphQueries()).thenReturn(more);
        assertTrue(repo.refreshQueries());
        assertEquals(List.of("genes", "traits"), ids(repo, "g1", "materialised_templates"));
        assertEquals(1, changes.get());

        // the database cannot be read: what was served goes on being served
        when(client.getGraphQueries()).thenThrow(new RuntimeException("connection refused"));
        assertFalse(repo.refreshQueries());
        assertEquals(List.of("genes", "traits"), ids(repo, "g1", "materialised_templates"));
        assertEquals(1, changes.get());
    }

    @Test
    void theGraphsAreListedInTheirOrderAndEdgePropsAreRead() {
        var documents = new LinkedHashMap<String, String>();
        documents.put("zeta", "{\"edge_props\": {\"grebi:type\": {}}}");
        documents.put("alpha", "{\"edge_props\": {}}");
        var client = client(documents);
        when(client.getGraphQueries()).thenReturn(null);
        var repo = new GrebiMetadataRepo(client);
        assertEquals(java.util.Set.of("alpha", "zeta"), repo.getGraphs());
        assertEquals(java.util.Set.of("grebi:type"), repo.getAllEdgeProps("zeta"));
    }
}
