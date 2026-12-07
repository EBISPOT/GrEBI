package uk.ac.ebi.grebi.repo;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.LinkedHashMap;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import uk.ac.ebi.grebi.GraphOrder;
import uk.ac.ebi.grebi.db.GrebiPostgresClient;

/**
 * What the dataload recorded about each graph. The metadata document of a
 * graph is read once, when the API starts: it is hundreds of megabytes and
 * changes only with a dataload.
 *
 * The materialised queries of a graph are not part of that document any more.
 * They are rows of graph_queries, one per query table, which a load of queries
 * changes between dataloads; they are read at the start and then polled, so a
 * new or replaced table is served without a restart. The metadata this hands
 * out has them where they always were, as `materialised_templates` and
 * `materialised_queries`. A database loaded before queries had rows has those
 * lists inside its document, and they are served from there.
 */
public class GrebiMetadataRepo {

    private static final Logger logger = LoggerFactory.getLogger(GrebiMetadataRepo.class);

    /** What a parameterised template's entry keeps: what the API routes and filters by, nothing of the run. */
    static final List<String> TEMPLATE_FIELDS = List.of(
            "id", "subgraph", "title", "kind", "mode", "params", "table", "columns", "closure_key");
    /** What a row carries for the loader and is no part of the entry the API serves. */
    static final List<String> ROW_ONLY_FIELDS = List.of("kind", "query_hash", "build");

    static final int POLL_SECONDS = Integer.parseInt(
            System.getenv().getOrDefault("GREBI_GRAPH_QUERIES_POLL_SECONDS", "30"));

    private final GrebiPostgresClient pgClient;
    // the documents as loaded, in the order the graphs are listed in
    private final Map<String, JsonObject> documents = new LinkedHashMap<>();
    // each graph's metadata as handed out: its document with the queries of graph_queries in place
    private volatile Map<String, Map<String, JsonElement>> graph2metadata = Map.of();
    // what the last read of graph_queries said, to tell when it changes
    private volatile String queriesSeen = null;
    private final List<Runnable> changeListeners = new CopyOnWriteArrayList<>();

    public GrebiMetadataRepo(GrebiPostgresClient pgClient) {
        this.pgClient = pgClient;
        var unorderedMetadata = pgClient.getGraphMetadata();
        for (String graph : GraphOrder.orderedSet(unorderedMetadata.keySet())) {
            documents.put(graph, unorderedMetadata.get(graph).getAsJsonObject());
        }
        // a stamped database says which build it is of beside the document, not in it
        var builds = pgClient.getGraphBuilds();
        for (var build : builds.entrySet()) {
            var document = documents.get(build.getKey());
            if (document != null && !document.has("build")) {
                document.add("build", build.getValue());
            }
        }
        refreshQueries();
    }

    public Set<String> getGraphs() {
        return documents.keySet();
    }

    public Map<String,JsonElement> getMetadata(String graph) {
        return graph2metadata.get(graph);
    }

    public Set<String> getAllEdgeProps(String graph) {
        return getMetadata(graph).get("edge_props").getAsJsonObject().keySet();
    }

    /** Called after the queries of any graph changed: what was computed from them is stale. */
    public void addChangeListener(Runnable listener) {
        changeListeners.add(listener);
    }

    /**
     * Read graph_queries and put each graph's queries in its metadata.
     * A read that fails keeps what was served before.
     *
     * @return whether anything changed
     */
    public synchronized boolean refreshQueries() {
        Map<String, List<JsonObject>> rows;
        try {
            rows = pgClient.getGraphQueries();
        } catch (RuntimeException e) {
            if (queriesSeen == null) {
                // nothing to keep: serve the documents as they are
                graph2metadata = compose(null);
                queriesSeen = "";
            }
            logger.error("Could not read graph_queries; keeping the queries as they were", e);
            return false;
        }
        String seen = String.valueOf(rows);
        if (seen.equals(queriesSeen)) {
            return false;
        }
        boolean first = queriesSeen == null;
        graph2metadata = compose(rows);
        queriesSeen = seen;
        if (!first) {
            logger.info("The materialised queries changed: {}", summary(rows));
            for (var listener : changeListeners) {
                try {
                    listener.run();
                } catch (RuntimeException e) {
                    logger.error("A listener of the materialised queries failed", e);
                }
            }
        } else {
            logger.info("Materialised queries: {}", summary(rows));
        }
        return !first;
    }

    private static String summary(Map<String, List<JsonObject>> rows) {
        if (rows == null) {
            return "no graph_queries table, served from the metadata documents";
        }
        var parts = new ArrayList<String>();
        for (var graph : rows.entrySet()) {
            parts.add(graph.getKey() + " " + graph.getValue().size());
        }
        return parts.isEmpty() ? "none in graph_queries" : String.join(", ", parts);
    }

    /**
     * Each graph's metadata: its document, with the two lists of queries made
     * from its rows of graph_queries. The rows are the whole truth for a graph
     * that says which build it is of, even when it has none (its queries are
     * not loaded yet, or were all removed). A graph without a build was loaded
     * before queries had rows and keeps the lists of its document.
     */
    private Map<String, Map<String, JsonElement>> compose(Map<String, List<JsonObject>> rows) {
        Map<String, Map<String, JsonElement>> composed = new LinkedHashMap<>();
        for (var document : documents.entrySet()) {
            Map<String, JsonElement> metadata = new LinkedHashMap<>(document.getValue().asMap());
            if (rows != null && document.getValue().has("build")) {
                List<JsonObject> queries = rows.getOrDefault(document.getKey(), List.of());
                JsonArray templates = new JsonArray();
                JsonArray standalone = new JsonArray();
                for (JsonObject row : queries) {
                    if ("parameterised".equals(string(row, "kind"))) {
                        JsonObject entry = new JsonObject();
                        for (String field : TEMPLATE_FIELDS) {
                            if (row.has(field)) {
                                entry.add(field, row.get(field));
                            }
                        }
                        templates.add(entry);
                    } else {
                        JsonObject entry = row.deepCopy();
                        for (String field : ROW_ONLY_FIELDS) {
                            entry.remove(field);
                        }
                        standalone.add(entry);
                    }
                }
                metadata.put("materialised_templates", templates);
                metadata.put("materialised_queries", standalone);
            }
            composed.put(document.getKey(), Collections.unmodifiableMap(metadata));
        }
        return composed;
    }

    private static String string(JsonObject object, String key) {
        var value = object.get(key);
        return value == null || value.isJsonNull() ? null : value.getAsString();
    }

    /** Poll graph_queries, so that a table loaded between dataloads is served without a restart. */
    public void startPolling() {
        if (POLL_SECONDS <= 0) {
            logger.info("graph_queries polling disabled (GREBI_GRAPH_QUERIES_POLL_SECONDS={})", POLL_SECONDS);
            return;
        }
        Thread poller = new Thread(() -> {
            logger.info("Polling graph_queries every {}s", POLL_SECONDS);
            while (true) {
                try {
                    Thread.sleep(POLL_SECONDS * 1000L);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                try {
                    refreshQueries();
                } catch (RuntimeException e) {
                    logger.error("Polling graph_queries failed", e);
                }
            }
        }, "graph-queries-poller");
        poller.setDaemon(true);
        poller.start();
    }
}
