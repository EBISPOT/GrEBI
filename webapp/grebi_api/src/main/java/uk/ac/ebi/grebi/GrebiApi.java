


package uk.ac.ebi.grebi;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.gson.Gson;
import com.google.gson.JsonElement;
import com.google.gson.internal.LinkedTreeMap;
import io.javalin.Javalin;
import io.javalin.compression.CompressionStrategy;
import io.javalin.http.HttpResponseException;
import io.javalin.http.NotFoundResponse;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.text.ParseException;
import java.util.*;
import java.util.function.Function;
import java.util.stream.Collectors;

import io.javalin.plugin.bundled.CorsPluginConfig;
import io.modelcontextprotocol.server.McpAsyncServer;
import io.modelcontextprotocol.server.McpServer;
import io.modelcontextprotocol.server.transport.HttpServletSseServerTransportProvider;
import io.modelcontextprotocol.spec.McpSchema.ServerCapabilities;

import org.eclipse.jetty.ee10.servlet.ServletHolder;
import org.springframework.data.domain.Sort;
import uk.ac.ebi.grebi.GraphOrder;
import uk.ac.ebi.grebi.db.CypherServiceClient;
import uk.ac.ebi.grebi.db.GrebiPostgresClient;
import uk.ac.ebi.grebi.repo.GrebiCypherRepo;
import uk.ac.ebi.grebi.repo.QueryTemplate;
import uk.ac.ebi.grebi.repo.GrebiQueryTemplatesRepo;
import uk.ac.ebi.grebi.db.PrefixService;
import uk.ac.ebi.grebi.db.EmbeddingServiceClient;
import uk.ac.ebi.grebi.repo.GrebiPostgresRepo;
import uk.ac.ebi.grebi.repo.GrebiMetadataRepo;


public class GrebiApi {

    // Metadata keys omitted from GET /api/v1/graphs/{graph} unless ?full is given.
    // These are only consumed server side (the /stats endpoint derives its counts
    // from `edges`) but dwarf everything else: for ebi_monarch_xspecies they are
    // ~150MB of the 150MB response. Use ?full=true to get them.
    static final List<String> BULK_METADATA_KEYS = List.of(
        "embedding_pca_models",
        "edges",
        "entity_prop_defs",
        "entity_props",
        "edge_prop_defs",
        "edge_props"
    );

    public static void main(String[] args) throws ParseException, org.apache.commons.cli.ParseException, IOException {

        GrebiCypherRepo cypher = null;
        GrebiPostgresRepo postgres = null;
        GrebiMetadataRepo metadata= null;
        GrebiQueryTemplatesRepo queryTemplates = new GrebiQueryTemplatesRepo();

        Set<String> postgresGraphs = null;
        Set<String> cypherGraphs = null;

        while(true) {
            try {
                postgres = new GrebiPostgresRepo();
                postgresGraphs = postgres.getGraphs();
                metadata = new GrebiMetadataRepo(postgres.getPgClient());
                metadata.startPolling();
                break;
            } catch(Throwable e) {
                System.out.println("Could not get graphs from one of the services. Retrying in 10 seconds...");
                e.printStackTrace();
                try {
                    Thread.sleep(10000);
                } catch (InterruptedException interruptedException) {
                    interruptedException.printStackTrace();
                }
            }
        }

        // Everything the API serves comes from PostgreSQL. A cypher service is
        // optional: given one, templates that have no materialised table can
        // still be run live (local development, the end to end tests).
        if(CypherServiceClient.isConfigured()) {
            for(int i = 0; i < 5 && cypher == null; ++ i) {
                try {
                    var repo = new GrebiCypherRepo();
                    cypherGraphs = repo.getGraphs();
                    if(!postgresGraphs.equals(cypherGraphs)) {
                        throw new RuntimeException("PostgreSQL/cypher service do not seem to contain the same graphs. Found: "
                                + String.join(",", postgresGraphs) + " for PostgreSQL and "
                                + String.join(",", cypherGraphs) + " for cypher service"
                        );
                    }
                    cypher = repo;
                } catch (Throwable e) {
                    System.out.println("Could not get graphs from cypher service. Retrying in 10 seconds ("+ (4-i) + " attempts left)");
                    e.printStackTrace();
                    try {
                        Thread.sleep(10000);
                    } catch (InterruptedException interruptedException) {
                        interruptedException.printStackTrace();
                    }
                }
            }
            if(cypher == null) {
                System.out.println("Cypher service is unavailable; only materialised query templates will be served");
            } else {
                System.out.println("Cypher service is available");
            }
        } else {
            System.out.println("No cypher service configured (GREBI_CYPHER_HOST); only materialised query templates will be served");
        }

        postgresGraphs = GraphOrder.orderedSet(postgresGraphs);

        System.out.println("Found graphs: " + String.join(",", postgresGraphs));
        postgres.refreshExampleEdgeCountCacheAsync(queryTemplates.getQueryTemplates());
        queryTemplates.addReloadListener(postgres::refreshExampleEdgeCountCacheAsync);

        // Initialize embedding service clients (one per graph with PCA models)
        Map<String, EmbeddingServiceClient> embeddingClients = new LinkedHashMap<>();
        for (String sg : postgresGraphs) {
            var meta = metadata.getMetadata(sg);
            if (meta != null && meta.containsKey("embedding_pca_models")) {
                embeddingClients.put(sg, new EmbeddingServiceClient(meta));
                System.out.println("Initialized embedding client for graph: " + sg);
            }
        }

        var port = Integer.parseInt(Objects.requireNonNullElse(System.getenv("GREBI_PORT"), "8090"));
        var app = createApp(cypher, postgres, metadata, postgresGraphs, queryTemplates, embeddingClients);

        // What a query shows before anything narrows it is counted ahead of the
        // first visitor, now and whenever a load of queries changes the tables.
        // The listener is added after the application's own, which forgets what
        // was counted from the old tables.
        final GrebiPostgresRepo countedIn = postgres;
        final GrebiMetadataRepo describedBy = metadata;
        final Set<String> servedGraphs = postgresGraphs;
        Runnable countWholeTableFacets = () ->
                countedIn.countWholeTableFacetsAsync(materialisedBuilds(describedBy, servedGraphs));
        countWholeTableFacets.run();
        metadata.addChangeListener(countWholeTableFacets);

        app.start("0.0.0.0", port);
    }

    /** The typed-table build of every materialised template and query of the given graphs. */
    static List<uk.ac.ebi.grebi.db.MaterialisedBuild> materialisedBuilds(GrebiMetadataRepo metadata, Set<String> graphs) {
        List<uk.ac.ebi.grebi.db.MaterialisedBuild> builds = new ArrayList<>();
        for (String graph : graphs) {
            Map<String, com.google.gson.JsonElement> md;
            try {
                md = metadata.getMetadata(graph);
            } catch (RuntimeException e) {
                continue;
            }
            if (md == null) {
                continue;
            }
            for (String key : List.of("materialised_templates", "materialised_queries")) {
                var el = md.get(key);
                if (el == null || !el.isJsonArray()) {
                    continue;
                }
                for (var entry : el.getAsJsonArray()) {
                    var build = uk.ac.ebi.grebi.db.MaterialisedBuild.fromMetadata(entry);
                    if (build != null) {
                        builds.add(build);
                    }
                }
            }
        }
        return builds;
    }

    /**
     * The configured, not yet started, application: main starts it on GREBI_PORT,
     * tests on a random localhost port with mocked repositories.
     */
    static Javalin createApp(
        final GrebiCypherRepo cypher,
        final GrebiPostgresRepo postgres,
        final GrebiMetadataRepo metadata,
        final Set<String> graphs,
        final GrebiQueryTemplatesRepo queryTemplates,
        final Map<String, EmbeddingServiceClient> embeddingClients
    ) {
        return createApp(cypher, postgres, metadata, graphs, queryTemplates, embeddingClients,
            NodeLookup.prefixServiceNormaliser());
    }

    /**
     * @param normaliser how the identifier lookup turns identifiers into the
     *                   graph's own CURIEs: the prefix service in production,
     *                   whatever a test wants otherwise.
     */
    static Javalin createApp(
        final GrebiCypherRepo cypher,
        final GrebiPostgresRepo postgres,
        final GrebiMetadataRepo metadata,
        final Set<String> graphs,
        final GrebiQueryTemplatesRepo queryTemplates,
        final Map<String, EmbeddingServiceClient> embeddingClients,
        final Function<List<String>, List<String>> normaliser
    ) {
        var stats = graphStats(postgres, metadata, graphs);

        Gson gson = new Gson();
        ResourceLimits limits = ResourceLimits.get();
        NodeLookup lookup = new NodeLookup(postgres, limits, normaliser);
        OpenApi openApi = OpenApi.load();

        // Serialized summary metadata per graph. The metadata document is loaded
        // once at startup; the queries in it change when a load of queries swaps a
        // table in, and what was made from them is then made again.
        final Map<String, String> summaryMetadataJson = new java.util.concurrent.ConcurrentHashMap<>();
        metadata.addChangeListener(() -> {
            summaryMetadataJson.clear();
            postgres.forgetMaterialisedRowCounts();
        });

        GrebiMcpServer mcpServer = new GrebiMcpServer(
            cypher, postgres, metadata, graphs, queryTemplates, lookup, stats
        );

        return Javalin.create(config -> {
                    config.http.compressionStrategy = CompressionStrategy.GZIP;
                    config.http.maxRequestSize = limits.maxRequestBodyBytes();
                    config.jetty.modifyServletContextHandler(ctx -> {
                        var holder = new ServletHolder(mcpServer.getTransportProvider());
                        holder.setAsyncSupported(true);
                        ctx.addServlet(holder, "/api/v1/mcp");
                    });

                    config.bundledPlugins.enableCors(cors -> {
                        cors.addRule(CorsPluginConfig.CorsRule::anyHost);
                    });
                    config.router.contextPath = System.getenv("GREBI_CONTEXT_PATH");
                    if(config.router.contextPath == null) {
                        config.router.contextPath = "";
                    }

                    // Javalin 7: routes are registered in the config block via config.routes
                    config.routes
                .before(ctx -> {
                    limits.checkRateLimit("http:" + ctx.ip());
                    limits.validateQueryString(ctx.queryString());
                    limits.validateQueryParams(ctx.queryParamMap());
                })
                .get("/api/health", ctx -> {
                    ctx.contentType("application/json");
                    ctx.result("{\"status\":\"ok\"}");
                })
                .get("/api/v1/openapi.json", ctx -> {
                    ctx.contentType("application/json");
                    ctx.result(openApi.json());
                })
                .get("/api/v1/openapi.yaml", ctx -> {
                    ctx.contentType("application/yaml");
                    ctx.result(openApi.yaml());
                })
                .get("/api/v1/mcp/catalogue", ctx -> {
                    ctx.contentType("application/json");
                    ctx.result(gson.toJson(mcpServer.catalogue()));
                })
                .get("/api/v1/stats", ctx -> {
                    ctx.contentType("application/json");
                    ctx.result(gson.toJson(stats));
                })
                .get("/api/v1/topics", ctx -> {
                    ctx.contentType("application/json");
                    ctx.result(gson.toJson(queryTemplates.getQueryTopics()));
                })
                .get("/api/v1/graphs", ctx -> {
                    ctx.contentType("application/json");
                    ctx.result(gson.toJson(graphs));
                })
                .get("/api/v1/graphs/{graph}", ctx -> {
                    ctx.contentType("application/json");
                    var graph = ctx.pathParam("graph");
                    var full = ctx.queryParam("full");
                    if(full != null && !full.equalsIgnoreCase("false")) {
                        // Opt-in to the complete metadata. This can be hundreds of MB
                        // (the `edges` type-pair matrix dominates), so it is serialized
                        // on demand and never cached.
                        var meta = new java.util.LinkedHashMap<>(metadata.getMetadata(graph));
                        meta.remove("embedding_pca_models");
                        ctx.result(gson.toJson(meta));
                        return;
                    }
                    ctx.result(summaryMetadataJson.computeIfAbsent(graph, g -> {
                        var meta = new java.util.LinkedHashMap<>(metadata.getMetadata(g));
                        for(String k : BULK_METADATA_KEYS) {
                            meta.remove(k);
                        }
                        return gson.toJson(meta);
                    }));
                })
                .get("/api/v1/graphs/{graph}/stats", ctx -> {
                    var graph = ctx.pathParam("graph");
                    ctx.contentType("application/json");

                    var meta = metadata.getMetadata(graph);

                    // Node counts by type from precomputed metadata
                    Map<String, Long> nodesByType = new LinkedHashMap<>();
                    var typesEl = meta.get("types");
                    if (typesEl != null && typesEl.isJsonObject()) {
                        for (var entry : typesEl.getAsJsonObject().entrySet()) {
                            if (entry.getValue().isJsonObject()) {
                                var countEl = entry.getValue().getAsJsonObject().get("count");
                                if (countEl != null) {
                                    nodesByType.put(entry.getKey(), countEl.getAsLong());
                                }
                            }
                        }
                    }

                    // Node counts by datasource from precomputed metadata
                    Map<String, Long> nodeDsByDs = new LinkedHashMap<>();
                    var nodeDsEl = meta.get("node_counts_by_datasource");
                    if (nodeDsEl != null && nodeDsEl.isJsonObject()) {
                        for (var entry : nodeDsEl.getAsJsonObject().entrySet()) {
                            nodeDsByDs.put(entry.getKey(), entry.getValue().getAsLong());
                        }
                    }

                    // Edge counts by type from metadata edges nested structure (srcType → edgeType → dstType → dsSig → count)
                    Map<String, Long> edgesByType = new LinkedHashMap<>();
                    var edgesEl = meta.get("edges");
                    if (edgesEl != null && edgesEl.isJsonObject()) {
                        for (var srcType : edgesEl.getAsJsonObject().entrySet()) {
                            if (!srcType.getValue().isJsonObject()) continue;
                            for (var edgeType : srcType.getValue().getAsJsonObject().entrySet()) {
                                if (!edgeType.getValue().isJsonObject()) continue;
                                long edgeTypeTotal = 0;
                                for (var dstType : edgeType.getValue().getAsJsonObject().entrySet()) {
                                    if (!dstType.getValue().isJsonObject()) continue;
                                    for (var dsSig : dstType.getValue().getAsJsonObject().entrySet()) {
                                        edgeTypeTotal += dsSig.getValue().getAsLong();
                                    }
                                }
                                edgesByType.merge(edgeType.getKey(), edgeTypeTotal, Long::sum);
                            }
                        }
                    }

                    // Edge counts by datasource from metadata edges nested structure
                    Map<String, Long> edgeDsByDs = new LinkedHashMap<>();
                    if (edgesEl != null && edgesEl.isJsonObject()) {
                        for (var srcType : edgesEl.getAsJsonObject().entrySet()) {
                            if (!srcType.getValue().isJsonObject()) continue;
                            for (var edgeType : srcType.getValue().getAsJsonObject().entrySet()) {
                                if (!edgeType.getValue().isJsonObject()) continue;
                                for (var dstType : edgeType.getValue().getAsJsonObject().entrySet()) {
                                    if (!dstType.getValue().isJsonObject()) continue;
                                    for (var dsSig : dstType.getValue().getAsJsonObject().entrySet()) {
                                        long count = dsSig.getValue().getAsLong();
                                        for (String ds : dsSig.getKey().split(",")) {
                                            edgeDsByDs.merge(ds, count, Long::sum);
                                        }
                                    }
                                }
                            }
                        }
                    }

                    var result = new LinkedHashMap<String, Object>();
                    result.put("node_counts_by_datasource", nodeDsByDs);
                    result.put("node_counts_by_type", nodesByType);
                    result.put("edge_counts_by_datasource", edgeDsByDs);
                    result.put("edge_counts_by_type", edgesByType);
                    ctx.result(gson.toJson(result));
                })
                .get("/api/v1/tables", ctx -> {
                    List<Map<String, Object>> tables = new ArrayList<>();
                    for (String graph : graphs) {
                        tables.addAll(materialisedTables(postgres, metadata, graph));
                    }
                    ctx.contentType("application/json");
                    ctx.result(gson.toJson(tables));
                })
                .get("/api/v1/graphs/{graph}/tables", ctx -> {
                    var graph = ctx.pathParam("graph");
                    if (!graphs.contains(graph)) {
                        throw new NotFoundResponse("Unknown graph " + graph);
                    }
                    ctx.contentType("application/json");
                    ctx.result(gson.toJson(materialisedTables(postgres, metadata, graph)));
                })
                .get("/api/v1/materialised_queries", ctx -> {
                    List<JsonElement> all_matqs = new ArrayList<>();
                    for(String graph : metadata.getGraphs()) {
                        var mqEl = metadata.getMetadata(graph).get("materialised_queries");
                        if (mqEl == null || !mqEl.isJsonArray()) {
                            continue;
                        }
                        for(var mq : mqEl.getAsJsonArray()) {
                            mq.getAsJsonObject().addProperty("graph", graph);
                            all_matqs.add(mq);
                        }
                    }
                    ctx.contentType("application/json");
                    ctx.result(gson.toJson(all_matqs));
                })
                .get("/api/v1/graphs/{graph}/materialised_queries", ctx -> {
                    var md = metadata.getMetadata(ctx.pathParam("graph"));
                    var mqEl = md.get("materialised_queries");
                    ctx.contentType("application/json");
                    ctx.result(gson.toJson(mqEl == null ? new com.google.gson.JsonArray() : mqEl));
                })
                .get("/api/v1/graphs/{graph}/materialised_queries/{queryid}", ctx -> {
                    var searchText = ctx.queryParam("q");
                    limits.validateText(searchText, "q");

                    Map<String, List<String>> filters = new LinkedHashMap<>();
                    List<String> facetFields = new ArrayList<>();
                    for(var param : ctx.queryParamMap().entrySet()) {
                        if(param.getKey().equals("q") ||
                                param.getKey().equals("page") ||
                                param.getKey().equals("size") ||
                                param.getKey().equals("exactMatch") ||
                                param.getKey().equals("includeObsoleteEntries") ||
                                param.getKey().equals("lang") ||
                                param.getKey().equals("facet")
                        ) {
                            continue;
                        }
                        filters.put(param.getKey(), param.getValue());
                    }
                    for(var facetField : ctx.queryParams("facet")) {
                        facetFields.add(facetField);
                    }
                    var page = limits.pageRequest(ctx.queryParam("page"), ctx.queryParam("size"));
                    var standaloneBuild = findMaterialisedBuild(
                            metadata, ctx.pathParam("graph"), "materialised_queries", ctx.pathParam("queryid"));
                    if (standaloneBuild == null) {
                        throw new NotFoundResponse("Materialised query " + ctx.pathParam("queryid")
                                + " not found for graph " + ctx.pathParam("graph"));
                    }
                    var res = postgres.searchMaterialisedQueryResultsPaginated(
                            standaloneBuild, searchText, filters, facetFields, page);
                    ctx.contentType("application/json");
                    ctx.json(res); // documented page shape (totalElements ...), as /query
                })
                .get("/api/v1/graphs/{graph}/query_templates", ctx -> {
                    var graph = ctx.pathParam("graph");
                    ctx.contentType("application/json");
                    ctx.header("cache-control", "no-cache");
                    ctx.result(gson.toJson(queryTemplates.getQueryTemplates().stream()
                            .filter(qt -> qt.graphs == null || qt.graphs.contains(graph))
                            // standalone materialised queries are browsable tables
                            // (/materialised_queries), not interactive templates
                            .filter(qt -> !qt.isStandaloneMaterialised())
                            // a template the dataload has not built yet is not offered
                            .filter(qt -> isServable(cypher, metadata, graph, qt))
                            .collect(Collectors.toList())));
                })
                .get("/api/v1/graphs/{graph}/query_templates/{templateId}", ctx -> {
                    var graph = ctx.pathParam("graph");
                    var templateId = ctx.pathParam("templateId");
                    var template = getQueryTemplateOrThrow(queryTemplates, cypher, metadata, graph, templateId);
                    ctx.contentType("application/json");
                    ctx.header("cache-control", "no-cache");
                    ctx.result(gson.toJson(template));
                })
                .get("/api/v1/graphs/{graph}/query/{templateId}.csv", ctx -> {
                    var graph = ctx.pathParam("graph");
                    var templateId = ctx.pathParam("templateId");
                    var template = getQueryTemplateOrThrow(queryTemplates, cypher, metadata, graph, templateId);
                    var sortBy = Objects.requireNonNullElse(ctx.queryParam("sortBy"), template.result_columns.get(0).column_id);
                    var sortDir = Objects.requireNonNullElse(ctx.queryParam("sortDir"), "asc");

                    var build = template.isParameterisedMaterialised()
                            ? findMaterialisedBuild(metadata, graph, "materialised_templates", templateId)
                            : null;
                    var args = splitQueryArgs(template, build, ctx.queryParamMap());
                    var params = args.params;

                    var sort = Sort.by(sortDir.equals("asc") ? Sort.Direction.ASC : Sort.Direction.DESC, sortBy);
                    // Free-text narrow, so a filtered table exports a filtered CSV.
                    // NB: not Objects.requireNonNullElse — that NPEs when both are
                    // absent (the common case: a query with no free-text narrow).
                    var searchText = firstNonNull(ctx.queryParam("q"), ctx.queryParam("filter"));
                    limits.validateText(searchText, "q");

                    ctx.future(() -> {
                        try {
                            var httpRes = ctx.res();
                            httpRes.setContentType("text/csv");
                            httpRes.setCharacterEncoding("UTF-8");
                            httpRes.setHeader("Content-Disposition", "attachment; filename=\"" + template.id + ".csv\"");
                            httpRes.setStatus(200);
                            var writer = httpRes.getWriter();

                            if (build != null) {
                                return java.util.concurrent.CompletableFuture.runAsync(() ->
                                        postgres.streamMaterialisedParameterisedCsv(graph, template, build, params, searchText, args.filters, sort, writer));
                            }

                            return cypher.runQueryFromTemplateStreamed(graph, template, params, sort, writer);
                        } catch (IOException e) {
                            throw new RuntimeException("Failed to write CSV response", e);
                        }
                    });
                })
                .get("/api/v1/graphs/{graph}/query/{templateId}", ctx -> {
                    var graph = ctx.pathParam("graph");
                    var templateId = ctx.pathParam("templateId");
                    var template = getQueryTemplateOrThrow(queryTemplates, cypher, metadata, graph, templateId);
                    var sortBy = Objects.requireNonNullElse(ctx.queryParam("sortBy"), template.result_columns.get(0).column_id);
                    var sortDir = Objects.requireNonNullElse(ctx.queryParam("sortDir"), "asc");
                    var page = limits.pageRequest(ctx.queryParam("page"), ctx.queryParam("size"),
                            Sort.by(sortDir.equals("asc") ? Sort.Direction.ASC : Sort.Direction.DESC, sortBy));

                    ctx.contentType("application/json");

                    var build = template.isParameterisedMaterialised()
                            ? findMaterialisedBuild(metadata, graph, "materialised_templates", templateId)
                            : null;
                    var args = splitQueryArgs(template, build, ctx.queryParamMap());
                    var params = args.params;

                    var resolve = "true".equals(ctx.queryParam("resolve"));
                    // Free-text narrow (materialised full templates only; ignored otherwise).
                    // NB: not Objects.requireNonNullElse — that NPEs when both are
                    // absent (the common case: a query with no free-text narrow).
                    var searchText = firstNonNull(ctx.queryParam("q"), ctx.queryParam("filter"));
                    limits.validateText(searchText, "q");

                    var res = serveQueryTemplate(cypher, postgres, metadata, graph, template, params, searchText, args.filters, resolve, page);

                    // Same serialiser as /search and /nodes: Spring's Page exposes
                    // totalElements etc. through getters, which Gson does not see
                    // (it wrote the private "total" field instead, so clients
                    // following the documented shape saw no total at all).
                    ctx.json(res);
                })
                .get("/api/v1/graphs/{graph}/query/{templateId}/matrix.csv", ctx -> {
                    var graph = ctx.pathParam("graph");
                    var template = getQueryTemplateOrThrow(queryTemplates, cypher, metadata, graph, ctx.pathParam("templateId"));
                    var matrix = serveQueryMatrix(cypher, postgres, metadata, limits, graph, template, ctx.queryParamMap());
                    var csv = new java.io.StringWriter();
                    // `rows` has been checked by now: it names the column the lines of the table are for
                    CsvExport.writeMatrix(csv, matrix, ctx.queryParam("rows").trim());
                    ctx.contentType("text/csv; charset=utf-8");
                    ctx.header("Content-Disposition", "attachment; filename=\"" + CsvExport.fileName(template.id, "_matrix.csv") + "\"");
                    ctx.result(csv.toString());
                })
                .get("/api/v1/graphs/{graph}/query/{templateId}/matrix", ctx -> {
                    var graph = ctx.pathParam("graph");
                    var template = getQueryTemplateOrThrow(queryTemplates, cypher, metadata, graph, ctx.pathParam("templateId"));
                    ctx.contentType("application/json");
                    ctx.result(gson.toJson(serveQueryMatrix(cypher, postgres, metadata, limits, graph, template, ctx.queryParamMap())));
                })
                .get("/api/v1/graphs/{graph}/nodes", ctx -> {
                    ctx.contentType("application/json");

                    Map<String, List<String>> filters = new LinkedHashMap<>();
                    for(var param : ctx.queryParamMap().entrySet()) {
                        if(param.getKey().equals("q") ||
                                param.getKey().equals("page") ||
                                param.getKey().equals("size") ||
                                param.getKey().equals("exactMatch") ||
                                param.getKey().equals("includeObsoleteEntries") ||
                                param.getKey().equals("resolve") ||
                                param.getKey().equals("maxValues") ||
                                param.getKey().equals("lang") ||
                                    param.getKey().equals("facet")
                        ) {
                            continue;
                        }
                        filters.put(param.getKey(), param.getValue());
                    }

                    var resolve = ! "false".equals(ctx.queryParam("resolve"));
                    ctx.json(ResolvedNodes.searchPage(
                        postgres,
                        ctx.pathParam("graph"),
                        null,
                        filters,
                        false,
                        resolve,
                        limits.maxValues(ctx.queryParam("maxValues")),
                        ctx.queryParam("lang"),
                        true,
                        limits.pageRequest(ctx.queryParam("page"), ctx.queryParam("size"))
                    ));
                })
                .post("/api/v1/graphs/{graph}/lookup", ctx -> {
                    // Many identifiers at once: the body is a JSON object with an
                    // "ids" array, a JSON array, or one identifier per line.
                    ctx.contentType("application/json");
                    var graph = ctx.pathParam("graph");
                    if (!graphs.contains(graph)) {
                        ctx.status(404).result(gson.toJson(Map.of("error", "Unknown graph " + graph)));
                        return;
                    }
                    var bodyBytes = ctx.bodyAsBytes();
                    limits.validateRequestBody(bodyBytes);
                    var ids = NodeLookup.parseIds(new String(bodyBytes, StandardCharsets.UTF_8));
                    var matchNames = "true".equals(ctx.queryParam("matchNames"));
                    var resolve = "true".equals(ctx.queryParam("resolve"));
                    var maxValues = limits.maxValues(ctx.queryParam("maxValues"));
                    ctx.result(gson.toJson(lookup.lookup(graph, ids, matchNames, resolve, ctx.queryParam("lang"), maxValues, true)));
                })
                .get("/api/v1/graphs/{graph}/nodes/{nodeId}", ctx -> {
                    ctx.contentType("application/json");

                    String nodeId = new String(Base64.getUrlDecoder().decode(ctx.pathParam("nodeId")));

                    var pgClient = postgres.getPgClient();
                    // with maxValues the node is abridged as it is read, so a hub node is never held whole
                    var maxValues = limits.maxValues(ctx.queryParam("maxValues"));
                    Map<String, Object> res;
                    if (maxValues != null) {
                        res = Abridgement.read(pgClient.fetchBlob(ctx.pathParam("graph"), nodeId), maxValues, ctx.queryParam("lang"));
                    } else {
                        var resolved = pgClient.resolveToList(ctx.pathParam("graph"), List.of(nodeId));
                        res = resolved.isEmpty() ? null : Languages.localise(resolved.get(0), ctx.queryParam("lang"));
                    }

                    if (res == null) {
                        ctx.status(404).result("{\"error\":\"Node not found\"}");
                        return;
                    }
                    ctx.result(gson.toJson(res));
                })
                .get("/api/v1/graphs/{graph}/nodes/{nodeId}/edge_counts", ctx -> {
                    var nodeId = new String(Base64.getUrlDecoder().decode(ctx.pathParam("nodeId")));
                    ctx.contentType("application/json");
                    ctx.header("cache-control", "public, max-age=600");
                    ctx.result(gson.toJson(postgres.getBothEdgeCounts(ctx.pathParam("graph"), nodeId)));
                })
                .get("/api/v1/graphs/{graph}/nodes/{nodeId}/incoming_edge_counts", ctx -> {
                    var nodeId = new String(Base64.getUrlDecoder().decode(ctx.pathParam("nodeId")));
                    ctx.contentType("application/json");
                    ctx.header("cache-control", "public, max-age=600");
                    ctx.result(gson.toJson(postgres.getIncomingEdgeCounts(ctx.pathParam("graph"), nodeId)));
                })
                .get("/api/v1/graphs/{graph}/nodes/{nodeId}/outgoing_edge_counts", ctx -> {
                    var nodeId = new String(Base64.getUrlDecoder().decode(ctx.pathParam("nodeId")));
                    ctx.contentType("application/json");
                    ctx.header("cache-control", "public, max-age=600");
                    ctx.result(gson.toJson(postgres.getOutgoingEdgeCounts(ctx.pathParam("graph"), nodeId)));
                })
                .post("/api/v1/graphs/{graph}/nodes/{nodeId}/resolve_single_edges", ctx -> {
                    var nodeId = new String(Base64.getUrlDecoder().decode(ctx.pathParam("nodeId")));
                    ctx.contentType("application/json");
                    var bodyBytes = ctx.bodyAsBytes();
                    limits.validateRequestBody(bodyBytes);
                    var body = new String(bodyBytes, StandardCharsets.UTF_8);
                    var items = gson.fromJson(body, GrebiPostgresClient.DirectionAndEdgeType[].class);
                    if (items == null || items.length == 0) {
                        ctx.result("{}");
                        return;
                    }
                    limits.validateResolveSingleEdgesCount(items.length);
                    var result = postgres.resolveSingleEdges(ctx.pathParam("graph"), nodeId, List.of(items));
                    ctx.result(gson.toJson(result));
                })
                .get("/api/v1/graphs/{graph}/nodes/{nodeId}/incoming_edges.csv", ctx -> edgeListCsv(ctx, postgres, "grebi:toNodeId", "incoming_edges"))
                .get("/api/v1/graphs/{graph}/nodes/{nodeId}/outgoing_edges.csv", ctx -> edgeListCsv(ctx, postgres, "grebi:fromNodeId", "outgoing_edges"))
                .get("/api/v1/graphs/{graph}/nodes/{nodeId}/incoming_edges", ctx -> {
                    var nodeId = new String(Base64.getUrlDecoder().decode(ctx.pathParam("nodeId")));
                    var sortBy = Objects.requireNonNullElse(ctx.queryParam("sortBy"), "grebi:type");
                    var sortDir = Objects.requireNonNullElse(ctx.queryParam("sortDir"), "asc");
                    var page = limits.pageRequest(ctx.queryParam("page"), ctx.queryParam("size"),
                            Sort.by(sortDir.equals("asc") ? Sort.Direction.ASC : Sort.Direction.DESC, sortBy));

                    Map<String, List<String>> extraFilters = new LinkedHashMap<>();
                    for(var queryParam : ctx.queryParamMap().entrySet()) {
                        var queryParamName = queryParam.getKey();
                        if(queryParamName.equals("page") || queryParamName.equals("size")
                                || queryParamName.equals("sortBy") || queryParamName.equals("sortDir")
                                || queryParamName.equals("facet")
                        ) {
                            continue;
                        }
                        extraFilters.put(queryParamName, queryParam.getValue());
                    }

                   var res = postgres.searchEdgesPaginated(ctx.pathParam("graph"),
                           "grebi:toNodeId", nodeId, extraFilters, sortBy, sortDir, page);
                   ctx.contentType("application/json");
                   ctx.result(gson.toJson(res));
                })
                .get("/api/v1/graphs/{graph}/nodes/{nodeId}/outgoing_edges", ctx -> {
                    var nodeId = new String(Base64.getUrlDecoder().decode(ctx.pathParam("nodeId")));
                    var sortBy = Objects.requireNonNullElse(ctx.queryParam("sortBy"), "grebi:type");
                    var sortDir = Objects.requireNonNullElse(ctx.queryParam("sortDir"), "asc");
                    var page = limits.pageRequest(ctx.queryParam("page"), ctx.queryParam("size"),
                            Sort.by(sortDir.equals("asc") ? Sort.Direction.ASC : Sort.Direction.DESC, sortBy));

                    Map<String, List<String>> extraFilters = new LinkedHashMap<>();
                    for(var queryParam : ctx.queryParamMap().entrySet()) {
                        var queryParamName = queryParam.getKey();
                        if(queryParamName.equals("page") || queryParamName.equals("size")
                                || queryParamName.equals("sortBy") || queryParamName.equals("sortDir")
                                || queryParamName.equals("facet")
                        ) {
                            continue;
                        }
                        extraFilters.put(queryParamName, queryParam.getValue());
                    }

                    var res = postgres.searchEdgesPaginated(ctx.pathParam("graph"),
                            "grebi:fromNodeId", nodeId, extraFilters, sortBy, sortDir, page);
                    ctx.contentType("application/json");
                    ctx.result(gson.toJson(res));
                })
                .get("/api/v1/graphs/{graph}/nodes/{nodeId}/incoming_edge_refs", ctx -> {
                    var nodeId = new String(Base64.getUrlDecoder().decode(ctx.pathParam("nodeId")));
                    var sortBy = Objects.requireNonNullElse(ctx.queryParam("sortBy"), "grebi:type");
                    var sortDir = Objects.requireNonNullElse(ctx.queryParam("sortDir"), "asc");
                    var page = limits.pageRequest(ctx.queryParam("page"), ctx.queryParam("size"),
                            Sort.by(sortDir.equals("asc") ? Sort.Direction.ASC : Sort.Direction.DESC, sortBy));

                    Map<String, List<String>> extraFilters = new LinkedHashMap<>();
                    for(var queryParam : ctx.queryParamMap().entrySet()) {
                        var queryParamName = queryParam.getKey();
                        if(queryParamName.equals("page") || queryParamName.equals("size")
                                || queryParamName.equals("sortBy") || queryParamName.equals("sortDir")
                                || queryParamName.equals("facet")
                        ) {
                            continue;
                        }
                        extraFilters.put(queryParamName, queryParam.getValue());
                    }

                    var res = postgres.searchEdgeRefsPaginated(ctx.pathParam("graph"),
                            "grebi:toNodeId", nodeId, extraFilters, sortBy, sortDir, page);
                    ctx.contentType("application/json");
                    ctx.result(gson.toJson(res));
                })
                .get("/api/v1/graphs/{graph}/nodes/{nodeId}/outgoing_edge_refs", ctx -> {
                    var nodeId = new String(Base64.getUrlDecoder().decode(ctx.pathParam("nodeId")));
                    var sortBy = Objects.requireNonNullElse(ctx.queryParam("sortBy"), "grebi:type");
                    var sortDir = Objects.requireNonNullElse(ctx.queryParam("sortDir"), "asc");
                    var page = limits.pageRequest(ctx.queryParam("page"), ctx.queryParam("size"),
                            Sort.by(sortDir.equals("asc") ? Sort.Direction.ASC : Sort.Direction.DESC, sortBy));

                    Map<String, List<String>> extraFilters = new LinkedHashMap<>();
                    for(var queryParam : ctx.queryParamMap().entrySet()) {
                        var queryParamName = queryParam.getKey();
                        if(queryParamName.equals("page") || queryParamName.equals("size")
                                || queryParamName.equals("sortBy") || queryParamName.equals("sortDir")
                                || queryParamName.equals("facet")
                        ) {
                            continue;
                        }
                        extraFilters.put(queryParamName, queryParam.getValue());
                    }

                    var res = postgres.searchEdgeRefsPaginated(ctx.pathParam("graph"),
                            "grebi:fromNodeId", nodeId, extraFilters, sortBy, sortDir, page);
                    ctx.contentType("application/json");
                    ctx.result(gson.toJson(res));
                })
                .get("/api/v1/graphs/{graph}/embedding_models", ctx -> {
                    var graph = ctx.pathParam("graph");
                    var client = embeddingClients.get(graph);
                    List<String> modelNames = (client != null) ? client.getAvailableModels() : List.of();
                    Set<String> embeddable = (client != null) ? client.getEmbeddableModels() : Set.of();
                    var result = new java.util.ArrayList<Map<String, Object>>();
                    for (String m : modelNames) {
                        result.add(Map.of("model", m, "can_embed", embeddable.contains(m)));
                    }
                    ctx.contentType("application/json");
                    ctx.result(gson.toJson(result));
                })
                .get("/api/v1/graphs/{graph}/semantic_search", ctx -> {
                    var graph = ctx.pathParam("graph");
                    var q = ctx.queryParam("q");
                    var model = ctx.queryParam("model");
                    var n = limits.vectorLimit(ctx.queryParam("n"));
                    var resolve = Boolean.parseBoolean(Objects.requireNonNullElse(ctx.queryParam("resolve"), "false"));
                    var maxValues = limits.maxValues(ctx.queryParam("maxValues"));

                    if (q == null || q.isBlank()) {
                        ctx.status(400).result("{\"error\":\"q parameter is required\"}");
                        return;
                    }
                    limits.validateText(q, "q");
                    if (model == null || model.isBlank()) {
                        ctx.status(400).result("{\"error\":\"model parameter is required\"}");
                        return;
                    }

                    var client = embeddingClients.get(graph);
                    if (client == null) {
                        ctx.status(400).result("{\"error\":\"No embedding models available for this graph\"}");
                        return;
                    }

                    float[] queryVector = client.embedText(model, q);

                    // Paged form: the nearest candidates (up to the vector limit) among
                    // those matching the filters, one page of them, and the type and
                    // datasource counts of all of them, so the page can be faceted and
                    // paged like the lexical search.
                    if (ctx.queryParam("page") != null || ctx.queryParam("size") != null) {
                        var pageable = limits.pageRequest(ctx.queryParam("page"), ctx.queryParam("size"));
                        var filters = nodeFilters(ctx);
                        var candidates = postgres.searchByVector(graph, model, queryVector, limits.maxVectorResults(), filters);
                        var facets = new LinkedHashMap<String, Map<String, Long>>();
                        facets.put("grebi:type", new LinkedHashMap<>());
                        facets.put("grebi:datasources", new LinkedHashMap<>());
                        for (var candidate : candidates) {
                            for (var t : candidate.type) facets.get("grebi:type").merge(t, 1L, Long::sum);
                            for (var ds : candidate.datasources) facets.get("grebi:datasources").merge(ds, 1L, Long::sum);
                        }
                        var from = (int) Math.min(pageable.getOffset(), candidates.size());
                        var to = Math.min(from + pageable.getPageSize(), candidates.size());
                        var hits = candidates.subList(from, to);
                        var lang = ctx.queryParam("lang");
                        // the hits' nodes in the language asked for: whole, or abridged with maxValues
                        var resolvedMap = resolve && !hits.isEmpty()
                                ? ResolvedNodes.byId(postgres.getPgClient(), graph, hits.stream().map(r -> r.nodeId).toList(), maxValues, lang, true)
                                : Map.<String, Map<String, Object>>of();
                        var content = new ArrayList<Map<String, Object>>();
                        for (var hit : hits) {
                            var row = resolvedMap.get(hit.nodeId);
                            if (row == null) {
                                row = new LinkedHashMap<>();
                                row.put("grebi:nodeId", hit.nodeId);
                                row.put("grebi:name", hit.name != null ? List.of(hit.name) : List.of());
                                row.put("grebi:type", hit.type);
                                row.put("grebi:datasources", hit.datasources);
                                row.put("grebi:sourceIds", hit.sourceIds);
                                row = Languages.localise(row, lang);
                            }
                            row.put("grebi:searchScore", 1.0 - hit.distance);
                            content.add(row);
                        }
                        ctx.contentType("application/json");
                        ctx.json(new GrebiFacetedResultsPage<>(content, facets, pageable, candidates.size()));
                        return;
                    }

                    var vectorResults = postgres.searchByVector(graph, model, queryVector, n);

                    if (resolve) {
                        var lang = ctx.queryParam("lang");
                        var nodeIds = vectorResults.stream().map(r -> r.nodeId).toList();
                        var resolvedMap = ResolvedNodes.byId(postgres.getPgClient(), graph, nodeIds, maxValues, lang, true);
                        var results = new java.util.ArrayList<Map<String, Object>>();
                        for (var vr : vectorResults) {
                            var resolved = resolvedMap.get(vr.nodeId);
                            if (resolved == null) {
                                resolved = new java.util.HashMap<>();
                                resolved.put("grebi:nodeId", vr.nodeId);
                                resolved.put("grebi:name", vr.name != null ? List.of(vr.name) : List.of());
                                resolved = Languages.localise(resolved, lang);
                            }
                            resolved.put("grebi:searchScore", 1.0 - vr.distance);
                            results.add(resolved);
                        }
                        ctx.contentType("application/json");
                        ctx.result(gson.toJson(results));
                    } else {
                        ctx.contentType("application/json");
                        ctx.result(gson.toJson(vectorResults));
                    }
                })
                .get("/api/v1/graphs/{graph}/nodes/{nodeId}/similar", ctx -> {
                    var graph = ctx.pathParam("graph");
                    var nodeId = new String(Base64.getUrlDecoder().decode(ctx.pathParam("nodeId")));
                    var n = limits.vectorLimit(ctx.queryParam("n"));
                    var modelParam = ctx.queryParam("model");
                    String model;
                    if (modelParam != null && !modelParam.isBlank()) {
                        model = modelParam;
                    } else {
                        // Default to first available model for this graph
                        var embClient = embeddingClients.get(graph);
                        var models = (embClient != null) ? embClient.getAvailableModels() : List.<String>of();
                        if (models.isEmpty()) {
                            ctx.status(404).result("{\"error\":\"No embedding models available for this graph\"}");
                            return;
                        }
                        model = models.get(0);
                    }

                    var nodeEmbedding = postgres.getNodeEmbedding(graph, nodeId, model);
                    if (nodeEmbedding == null) {
                        ctx.status(404).result("{\"error\":\"No embedding found for this node and model\"}");
                        return;
                    }

                    var results = postgres.searchByVector(graph, model, nodeEmbedding, n);
                    ctx.contentType("application/json");
                    ctx.result(gson.toJson(results));
                })
                .get("/api/v1/graphs/{graph}/edges", ctx -> {
                    var sortBy = Objects.requireNonNullElse(ctx.queryParam("sortBy"), "grebi:type");
                    var sortDir = Objects.requireNonNullElse(ctx.queryParam("sortDir"), "asc");
                    var page = limits.pageRequest(ctx.queryParam("page"), ctx.queryParam("size"),
                            Sort.by(sortDir.equals("asc") ? Sort.Direction.ASC : Sort.Direction.DESC, sortBy));

                    Map<String, List<String>> filters = new LinkedHashMap<>();
                    for(var queryParam : ctx.queryParamMap().entrySet()) {
                        var queryParamName = queryParam.getKey();
                        if(queryParamName.equals("page") || queryParamName.equals("size")
                                || queryParamName.equals("sortBy") || queryParamName.equals("sortDir")
                        ) {
                            continue;
                        }
                        filters.put(queryParamName, queryParam.getValue());
                    }

                    var res = postgres.searchEdges(ctx.pathParam("graph"),
                            filters, sortBy, sortDir, page);
                    ctx.contentType("application/json");
                    ctx.result(gson.toJson(res));
                })
                .get("/api/v1/graphs/{graph}/edges/{edgeId}", ctx -> {
                    var rawEdgeId = new String(Base64.getUrlDecoder().decode(ctx.pathParam("edgeId")));
                    var graph = ctx.pathParam("graph");
                    // Edge IDs from Neo4j are graph-prefixed, but the resolver stores them without
                    var edgeId = rawEdgeId.startsWith(graph + ":") ? rawEdgeId.substring(graph.length() + 1) : rawEdgeId;
                    var pgClient = postgres.getPgClient();
                    var resolved = pgClient.resolveToMap(graph, List.of(edgeId));
                    var edge = resolved.get(edgeId);
                    if (edge == null) {
                        ctx.status(404).result("{\"error\":\"Edge not found\"}");
                        return;
                    }
                    Map<String, Object> refs = (Map<String, Object>) edge.get("_refs");
                    if (refs != null) {
                        Map<String, Object> retEdge = new LinkedHashMap<>(edge);
                        var fromNodeId = (String) edge.get("grebi:fromNodeId");
                        var toNodeId = (String) edge.get("grebi:toNodeId");
                        if (fromNodeId != null && refs.containsKey(fromNodeId)) {
                            retEdge.put("from", refs.get(fromNodeId));
                        }
                        if (toNodeId != null && refs.containsKey(toNodeId)) {
                            retEdge.put("to", refs.get(toNodeId));
                        }
                        edge = retEdge;
                    }
                    ctx.contentType("application/json");
                    ctx.result(gson.toJson(edge));
                })
//                .get("/api/v1/edge_types", ctx -> {
//                    ctx.contentType("application/json");
//                    ctx.result(gson.toJson(type));
//                })
                .get("/api/v1/collections", ctx -> {
                    ctx.contentType("application/json");
                    ctx.result("{}");
                })
                .get("/api/v1/normalise_curies", ctx -> {
                    var iris_or_curies = ctx.queryParams("iris_or_curies");
                    ctx.contentType("application/json");

                    var res = PrefixService.get().reprefix(iris_or_curies);
                    ctx.result(gson.toJson(Map.of("curies", res)));
                })
                .get("/api/v1/graphs/{graph}/search.csv", ctx -> {
                    var graph = ctx.pathParam("graph");
                    var searchText = ctx.queryParam("q");
                    limits.validateText(searchText, "q");
                    var filters = nodeFilters(ctx);
                    var exactMatch = "true".equals(ctx.queryParam("exactMatch"));
                    ctx.future(() -> {
                        try {
                            var writer = csvResponse(ctx, "search.csv");
                            return java.util.concurrent.CompletableFuture.runAsync(() -> {
                                try {
                                    CsvExport.writeNodes(writer, page -> postgres.searchNodesPaginated(graph, searchText, filters, exactMatch, false,
                                            org.springframework.data.domain.PageRequest.of(page, CsvExport.PAGE_SIZE)).getContent());
                                    writer.flush();
                                } catch (IOException e) {
                                    throw new RuntimeException("Failed to write CSV response", e);
                                }
                            });
                        } catch (IOException e) {
                            throw new RuntimeException("Failed to write CSV response", e);
                        }
                    });
                })
                .get("/api/v1/graphs/{graph}/search", ctx -> {
                    var searchText = ctx.queryParam("q");
                    limits.validateText(searchText, "q");

                    Map<String, List<String>> filters = new LinkedHashMap<>();
                    for(var param : ctx.queryParamMap().entrySet()) {
                        if(param.getKey().equals("q") ||
                                param.getKey().equals("page") ||
                                param.getKey().equals("size") ||
                                param.getKey().equals("exactMatch") ||
                                param.getKey().equals("includeObsoleteEntries") ||
                                param.getKey().equals("resolve") ||
                                param.getKey().equals("maxValues") ||
                                param.getKey().equals("lang") ||
                                    param.getKey().equals("facet")
                        ) {
                            continue;
                        }
                        filters.put(param.getKey(), param.getValue());
                    }
                    var resolve = ! "false".equals(ctx.queryParam("resolve"));
                    var exactMatch = "true".equals(ctx.queryParam("exactMatch"));
                    var page = limits.pageRequest(ctx.queryParam("page"), ctx.queryParam("size"));
                    var res = ResolvedNodes.searchPage(postgres, ctx.pathParam("graph"), searchText, filters, exactMatch, resolve,
                        limits.maxValues(ctx.queryParam("maxValues")), ctx.queryParam("lang"), true, page);
                    ctx.contentType("application/json");
                    ctx.json(res);
                })
                .get("/api/v1/graphs/{graph}/suggest", ctx -> {
                    limits.validateText(ctx.queryParam("q"), "q");
                    var res = postgres.autocomplete(ctx.pathParam("graph"), ctx.queryParam("q"));
                    ctx.contentType("application/json");
                    ctx.json(res);
                })
                .exception(ResourceLimits.ResourceLimitException.class, (e, ctx) -> {
                    ctx.status(e.statusCode());
                    ctx.contentType("application/json");
                    ctx.result(gson.toJson(Map.of("error", e.getMessage())));
                })
                .exception(HttpResponseException.class, (e, ctx) -> {
                    ctx.status(e.getStatus());
                    ctx.contentType("application/json");
                    ctx.result(gson.toJson(Map.of("error", e.getMessage())));
                })
                .exception(Exception.class, (e, ctx) -> {
                    ctx.status(500);
                    ctx.contentType("application/json");
                    // an exception without a message (a bare NPE) must still produce the JSON body
                    var message = Objects.requireNonNullElse(e.getMessage(), e.getClass().getSimpleName());
                    ctx.result(gson.toJson(Map.of("error", message)));
                    e.printStackTrace();
                });
                });
    }

    private static QueryTemplate getQueryTemplateOrThrow(
        GrebiQueryTemplatesRepo queryTemplates,
        GrebiCypherRepo cypher,
        GrebiMetadataRepo metadata,
        String graph,
        String templateId
    ) {
        var template = queryTemplates.getQueryTemplates().stream()
            .filter(qt -> qt.id.equals(templateId) && (qt.graphs == null || qt.graphs.contains(graph)))
            .findFirst()
            .orElseThrow(() -> new NotFoundResponse(
                "Query template " + templateId + " not found for graph " + graph
            ));
        if (!isServable(cypher, metadata, graph, template)) {
            throw new NotFoundResponse(notBuiltMessage(template, graph));
        }
        return template;
    }

    /**
     * Whether this instance can serve the template on the graph. A template is
     * served from the table the dataload materialised for it; one without a
     * table (a template added since the last dataload, or `materialise: false`)
     * can only be run live, which takes a cypher service.
     */
    static boolean isServable(GrebiCypherRepo cypher, GrebiMetadataRepo metadata, String graph, QueryTemplate template) {
        return cypher != null
            || (template.isParameterisedMaterialised()
                && findMaterialisedBuild(metadata, graph, "materialised_templates", template.id) != null);
    }

    static String notBuiltMessage(QueryTemplate template, String graph) {
        return "Query template " + template.id + " has no materialised table in graph " + graph
            + ": the dataload has not built it, and there is no cypher service to run it live";
    }

    /**
     * The materialised tables of a graph: the whole results of its query
     * templates and of its standalone materialised queries, as the dataload
     * recorded them in the graph metadata. A release publishes each of them as
     * files, with the columns listed here.
     */
    static List<Map<String, Object>> materialisedTables(
            GrebiPostgresRepo postgres, GrebiMetadataRepo metadata, String graph) {
        List<Map<String, Object>> tables = new ArrayList<>();
        var md = metadata.getMetadata(graph);
        for (String key : List.of("materialised_templates", "materialised_queries")) {
            var el = md.get(key);
            if (el == null || !el.isJsonArray()) {
                continue;
            }
            for (var entry : el.getAsJsonArray()) {
                var build = uk.ac.ebi.grebi.db.MaterialisedBuild.fromMetadata(entry);
                if (build == null || build.id == null) {
                    continue;
                }
                Map<String, Object> table = new LinkedHashMap<>();
                table.put("id", build.id);
                table.put("graph", graph);
                for (String text : List.of("title", "description")) {
                    var value = entry.getAsJsonObject().get(text);
                    if (value != null && value.isJsonPrimitive()) {
                        table.put(text, value.getAsString());
                    }
                }
                table.put("kind", key.equals("materialised_templates") ? "parameterised" : "standalone");
                table.put("columns", build.fileColumns());
                var rows = postgres.countMaterialisedRows(build);
                if (rows != null) {
                    table.put("num_rows", rows);
                }
                tables.add(table);
            }
        }
        tables.sort(java.util.Comparator.comparing(t -> (String) t.get("id")));
        return tables;
    }

    /**
     * The node and edge counts of each graph, as /api/v1/stats serves them.
     * Nodes are counted; edges are summed from the graph metadata, which holds
     * the count of every (source types, edge type, target types, datasources).
     */
    static Map<String, Map<String, Object>> graphStats(
            GrebiPostgresRepo postgres, GrebiMetadataRepo metadata, Set<String> graphs) {
        Map<String, Map<String, Object>> stats = new LinkedHashMap<>();
        for (String graph : graphs) {
            long edges = 0;
            var edgesEl = metadata.getMetadata(graph).get("edges");
            if (edgesEl != null && edgesEl.isJsonObject()) {
                for (var srcType : edgesEl.getAsJsonObject().entrySet()) {
                    if (!srcType.getValue().isJsonObject()) continue;
                    for (var edgeType : srcType.getValue().getAsJsonObject().entrySet()) {
                        if (!edgeType.getValue().isJsonObject()) continue;
                        for (var dstType : edgeType.getValue().getAsJsonObject().entrySet()) {
                            if (!dstType.getValue().isJsonObject()) continue;
                            for (var dsSig : dstType.getValue().getAsJsonObject().entrySet()) {
                                edges += dsSig.getValue().getAsLong();
                            }
                        }
                    }
                }
            }
            Map<String, Object> graphStats = new LinkedHashMap<>();
            graphStats.put("num_nodes", postgres.countNodes(graph));
            graphStats.put("num_edges", edges);
            stats.put(graph, graphStats);
        }
        return stats;
    }

    /** Query-string keys of a /query request that are neither template
     *  parameters nor facet selections. */
    private static final Set<String> QUERY_CONTROL_KEYS = Set.of(
            "page", "size", "templateId", "graph", "sortBy", "sortDir", "resolve", "q", "filter");

    /** A /query request's query string, split into template parameters and
     *  facet selections. */
    static final class QueryArgs {
        final Map<String, List<String>> params = new HashMap<>();
        final Map<String, List<String>> filters = new LinkedHashMap<>();
    }

    /**
     * Split a /query request's query string: a key naming one of the template's
     * parameters is a parameter; otherwise, when a typed-table build exists and
     * the key names one of its result columns, it is a facet selection (the
     * column's value must be one of the given values); anything else is passed
     * on as a parameter, to be rejected as unknown exactly as before.
     */
    static QueryArgs splitQueryArgs(QueryTemplate template, uk.ac.ebi.grebi.db.MaterialisedBuild build,
            Map<String, List<String>> queryParams) {
        return splitQueryArgs(template, build, queryParams, Set.of());
    }

    /** As above, for a request with control keys of its own (a matrix's `rows`, `columns` and so on). */
    static QueryArgs splitQueryArgs(QueryTemplate template, uk.ac.ebi.grebi.db.MaterialisedBuild build,
            Map<String, List<String>> queryParams, Set<String> moreControlKeys) {
        var out = new QueryArgs();
        for (var e : queryParams.entrySet()) {
            String key = e.getKey();
            if (QUERY_CONTROL_KEYS.contains(key) || moreControlKeys.contains(key)) {
                continue;
            }
            boolean templateParam = template.params != null
                    && template.params.stream().anyMatch(p -> key.equals(p.param_id));
            if (!templateParam && build != null && build.column(key) != null) {
                out.filters.put(key, e.getValue());
            } else {
                out.params.put(key, e.getValue());
            }
        }
        return out;
    }

    /** First non-null of the given values, or null if all are null. Unlike
     *  {@link java.util.Objects#requireNonNullElse}, which throws when the fallback
     *  is also null, this tolerates every value being null — the common case for an
     *  optional query param (e.g. `q`/`filter`), where a plain query carries neither. */
    static String firstNonNull(String... values) {
        for (String v : values) {
            if (v != null) {
                return v;
            }
        }
        return null;
    }

    /** The typed-table build recorded for an entry with this id in the given
     *  graph_metadata list, or null when there is none (or the metadata predates
     *  typed tables — then serving falls back to live Cypher). */
    static uk.ac.ebi.grebi.db.MaterialisedBuild findMaterialisedBuild(
            GrebiMetadataRepo metadata, String graph, String metadataKey, String id) {
        try {
            var md = metadata.getMetadata(graph);
            var el = md.get(metadataKey);
            if (el == null || !el.isJsonArray()) {
                return null;
            }
            for (var e : el.getAsJsonArray()) {
                if (e.isJsonObject()) {
                    var idEl = e.getAsJsonObject().get("id");
                    if (idEl != null && id.equals(idEl.getAsString())) {
                        return uk.ac.ebi.grebi.db.MaterialisedBuild.fromMetadata(e);
                    }
                }
            }
        } catch (Exception ignored) {
            // Missing/malformed metadata -> treat as not built (fall back to live).
        }
        return null;
    }

    /**
     * Serve a query template: from the Postgres closure path when a materialisation
     * has been built for this graph, otherwise live via Cypher.
     * `filters` (result column -> selected values) narrow the full materialised
     * path only; the other paths have no stored columns to filter on.
     */
    static org.springframework.data.domain.Page<Map<String, Object>> serveQueryTemplate(
            GrebiCypherRepo cypher, GrebiPostgresRepo postgres, GrebiMetadataRepo metadata,
            String graph, QueryTemplate template, Map<String, List<String>> params,
            String searchText, Map<String, List<String>> filters,
            boolean resolve, org.springframework.data.domain.Pageable page) {

        var build = template.isParameterisedMaterialised()
                ? findMaterialisedBuild(metadata, graph, "materialised_templates", template.id)
                : null;
        if (build != null) {
            // Materialised: closure filter + optional free-text + facet selections, with facets, from Postgres.
            return postgres.runMaterialisedParameterisedPaginated(graph, template, build, params, searchText, filters, resolve, page);
        }

        if (cypher == null) {
            throw new NotFoundResponse(notBuiltMessage(template, graph));
        }
        // Live path: free-text narrow (searchText) is not supported and is ignored.
        return cypher.runQueryFromTemplatePaginated(graph, template, params, resolve, page);
    }

    /**
     * The matrix of a query template: a pivot of its rows over two result
     * columns (see MatrixRequest for what the query string asks for). From the
     * template's materialised table when the graph has one, filtered as a query
     * is, by the template's parameters, the free text and the facet selections;
     * otherwise from the rows of a live run, as far as paging reaches into
     * them, with `truncated` saying whether there were more.
     *
     * @throws io.javalin.http.BadRequestResponse for a request that asks for something the template cannot give
     */
    static Matrix serveQueryMatrix(
            GrebiCypherRepo cypher, GrebiPostgresRepo postgres, GrebiMetadataRepo metadata, ResourceLimits limits,
            String graph, QueryTemplate template, Map<String, List<String>> queryParams) {

        var found = template.isParameterisedMaterialised()
                ? findMaterialisedBuild(metadata, graph, "materialised_templates", template.id)
                : null;
        // A table from before node ids were stored has nothing to key a node
        // axis by; the matrix of such a template is made from a live run.
        var build = found != null && found.usesNodeIdClosure() ? found : null;
        Function<String, String> columnType = build != null
                ? column -> build.column(column) == null ? null : build.columnType(column)
                : column -> template.result_columns.stream()
                        .filter(c -> column.equals(c.column_id)).findFirst()
                        .map(c -> Objects.requireNonNullElse(c.column_type, "")).orElse(null);

        List<QueryTemplate.Parameter> templateParams = template.params == null ? List.of() : template.params;
        MatrixRequest request;
        QueryArgs args;
        var q = queryParams.get("q");
        var filter = queryParams.get("filter");
        var searchText = firstNonNull(q == null || q.isEmpty() ? null : q.get(0), filter == null || filter.isEmpty() ? null : filter.get(0));
        try {
            request = MatrixRequest.parse(queryParams, columnType);
            args = splitQueryArgs(template, build, queryParams, MatrixRequest.KEYS);
            for (var key : args.params.keySet()) {
                if (templateParams.stream().noneMatch(p -> p.param_id.equals(key))) {
                    throw new IllegalArgumentException(columnType.apply(key) != null
                            ? key + " is a result column, and narrowing by one needs a materialised table of "
                                    + template.id + " to pivot, which graph " + graph + " does not have"
                            : "Unknown parameter " + key + " for query template " + template.id + (templateParams.isEmpty()
                                    ? ", which has none"
                                    : "; its parameters are: " + templateParams.stream().map(p -> p.param_id).collect(Collectors.joining(", "))));
                }
            }
            for (var p : templateParams) {
                var values = args.params.get(p.param_id);
                if (values == null || values.isEmpty()) {
                    // A live run needs every parameter. A materialised table
                    // holds the rows of every value, so there a parameter left
                    // out narrows nothing.
                    if (p.param_default == null && build == null) {
                        throw new IllegalArgumentException("Parameter " + p.param_id + " is required but not provided");
                    }
                    continue;
                }
                if (values.size() > 1) {
                    throw new IllegalArgumentException("Parameter " + p.param_id + " may be given only once");
                }
                if ("float".equals(p.param_type)) {
                    try {
                        Double.parseDouble(values.get(0));
                    } catch (NumberFormatException e) {
                        throw new IllegalArgumentException("Parameter " + p.param_id + " must be a number: " + values.get(0));
                    }
                }
            }
        } catch (IllegalArgumentException e) {
            throw new io.javalin.http.BadRequestResponse(e.getMessage());
        }
        limits.validateText(searchText, "q");

        if (build != null) {
            return postgres.pivotMaterialisedParameterised(graph, template, build, args.params, searchText, args.filters, request);
        }
        if (cypher == null) {
            throw new NotFoundResponse("The matrix of query template " + template.id + " in graph " + graph
                + " needs a materialised table that stores node ids, which a newer dataload builds, or a cypher service to run it live");
        }
        // Live: the rows a client could page through, in the default order of the query.
        long limit = limits.maxPageOffset();
        var rows = cypher.runQueryFromTemplateLimited(graph, template, args.params,
                Sort.by(Sort.Direction.ASC, template.result_columns.get(0).column_id), limit + 1);
        boolean truncated = rows.size() > limit;
        var matrix = MatrixPivot.pivot(request, columnType, graph, truncated ? rows.subList(0, (int) limit) : rows);
        matrix.truncated = truncated;
        return matrix;
    }

    /** The node search's filters: every query parameter that is not a control. */
    private static Map<String, List<String>> nodeFilters(io.javalin.http.Context ctx) {
        Map<String, List<String>> filters = new LinkedHashMap<>();
        for (var param : ctx.queryParamMap().entrySet()) {
            if (Set.of("q", "page", "size", "exactMatch", "includeObsoleteEntries", "resolve", "maxValues", "lang", "facet", "model", "n").contains(param.getKey())) {
                continue;
            }
            filters.put(param.getKey(), param.getValue());
        }
        return filters;
    }

    /** Starts a CSV download and hands back its writer. */
    private static java.io.PrintWriter csvResponse(io.javalin.http.Context ctx, String fileName) throws IOException {
        var httpRes = ctx.res();
        httpRes.setContentType("text/csv");
        httpRes.setCharacterEncoding("UTF-8");
        httpRes.setHeader("Content-Disposition", "attachment; filename=\"" + fileName + "\"");
        httpRes.setStatus(200);
        return httpRes.getWriter();
    }

    /** A node's incoming or outgoing edges as CSV, with the same filters and sort as the JSON list. */
    private static void edgeListCsv(io.javalin.http.Context ctx, uk.ac.ebi.grebi.repo.GrebiPostgresRepo postgres, String filterField, String what) {
        var graph = ctx.pathParam("graph");
        var nodeId = new String(Base64.getUrlDecoder().decode(ctx.pathParam("nodeId")));
        var sortBy = Objects.requireNonNullElse(ctx.queryParam("sortBy"), "grebi:type");
        var sortDir = Objects.requireNonNullElse(ctx.queryParam("sortDir"), "asc");
        Map<String, List<String>> extraFilters = new LinkedHashMap<>();
        for (var queryParam : ctx.queryParamMap().entrySet()) {
            if (Set.of("page", "size", "sortBy", "sortDir", "facet").contains(queryParam.getKey())) {
                continue;
            }
            extraFilters.put(queryParam.getKey(), queryParam.getValue());
        }
        var sort = Sort.by(sortDir.equals("asc") ? Sort.Direction.ASC : Sort.Direction.DESC, sortBy);
        ctx.future(() -> {
            try {
                var writer = csvResponse(ctx, CsvExport.fileName(nodeId, "_" + what + ".csv"));
                return java.util.concurrent.CompletableFuture.runAsync(() -> {
                    try {
                        CsvExport.writeEdges(writer, page -> postgres.searchEdgesPaginated(graph, filterField, nodeId, extraFilters, sortBy, sortDir,
                                org.springframework.data.domain.PageRequest.of(page, CsvExport.PAGE_SIZE, sort)).getContent());
                        writer.flush();
                    } catch (IOException e) {
                        throw new RuntimeException("Failed to write CSV response", e);
                    }
                });
            } catch (IOException e) {
                throw new RuntimeException("Failed to write CSV response", e);
            }
        });
    }
}
