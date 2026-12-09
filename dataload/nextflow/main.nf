
nextflow.enable.dsl=2

import groovy.json.JsonSlurper
import groovy.json.JsonOutput
import groovy.yaml.YamlSlurper

// The parameters come before the includes: a module sees the parameters as
// they are when it is included, and the processes read some of them.
params.out = "$GREBI_OUT_DIR"
params.subgraphs = "$GREBI_SUBGRAPHS"
params.query_yamls_path = "$GREBI_QUERY_YAMLS_PATH"
params.neo_mem = "140g"
params.neo_query_mem = "140g"
params.pg_shared_buffers = "2GB"
params.pg_work_mem = "256MB"
params.pg_maintenance_work_mem = "1GB"
// Index-build maintenance_work_mem for the external Postgres specifically; it
// sizes the parallel-build shared memory segment and that server is not ours to
// resize. Defaulted here so it is never undefined — populate_external_postgres
// tests it with a ternary and would silently omit the setting otherwise.
params.external_pg_maintenance_work_mem = "1GB"
params.pg_parallel_workers = 2
params.pg_max_wal_size = "4GB"
params.pg_build_shared_buffers = "2GB"
params.pg_build_work_mem = "256MB"
params.pg_build_maintenance_work_mem = "1GB"
params.pg_build_max_wal_size = "4GB"
params.pg_build_effective_cache_size = "4GB"
params.integration_neo_heap = "512m"
params.integration_pg_shared_buffers = "128MB"
params.integration_pg_work_mem = "64MB"
params.integration_pg_maintenance_work_mem = "256MB"
params.integration_pg_max_wal_size = "1GB"
params.docker_image = "ghcr.io/ebispot/grebi_combined:dev"
params.dataload_home = "$GREBI_DATALOAD_HOME"
params.grebi_home = "$GREBI_HOME"
params.downloads_path = "$GREBI_DOWNLOADS_PATH"
params.external_postgres = false
params.export_snapshots = false
params.make_docs = false
// The standalone postgres.tar.xz artifact (not part of release.tar.xz —
// construct_release packages postgres_data directly). Disabled on codon for
// now: the tarball put the scratch over its /hps/nobackup disk quota and
// nothing downstream consumes it yet.
params.package_postgres = true
// Where the results of the materialised queries are kept, one directory per
// query and hash, outside the task directories: a query already there is not
// run again, whatever happens to the task that ran it.
params.query_store = "${params.out}/query_store"
// How what an update of the queries needs later is published under out/ (the
// files linking reads, in out/linking, and the query tables, in
// out/query_tables): copy, or link where out/ and the work directory share a
// filesystem and the files are large.
params.kept_publish_mode = "copy"
// Whether each Neo4j store is put through Neo4j's consistency check when it
// is made. It reads every record: for the test graphs, not for a store of a
// terabyte.
params.neo4j_check = false
// Whether the store neo4j-admin imported is made smaller, and read-only, by
// grebi_optimise_neo (see 06_create_neo_db/neo4j_import.sh). Without it the
// store is as the import wrote it, and can be written to.
params.neo4j_optimise = true
// Whether Neo4j runs on the store it is given rather than on a copy. Not in a
// dataload, where the store is create_neo's output; the update of queries
// between dataloads (queries.nf) runs on a store kept for that purpose.
params.neo4j_in_place = false
// Where a run of the materialised queries puts its copy of the Neo4j store;
// empty for its task directory. A directory on a RAM disk (/dev/shm/grebi)
// has the whole store in memory: the task then asks for the size of the store
// on top of neo_query_task_mem, and neo_query_pagecache can be small, the
// store being in memory already. The copy is removed when the run ends.
params.neo4j_work_dir = ""
// The largest store a RAM disk given as neo4j_work_dir holds ("900 GB");
// empty for any. The queries of a graph whose store is larger are run as
// without neo4j_work_dir and query_tasks: by one task, on a copy in its task
// directory.
params.neo4j_work_dir_capacity = ""
// Neo4j's page cache for those runs (16g, say); empty for what Neo4j gives
// itself, which is half of the machine's memory less the heap.
params.neo_query_pagecache = ""
// What a task that runs queries asks for, besides a copy of the store in
// memory: Neo4j's heap (neo_query_mem), its page cache and the rest.
params.neo_query_task_mem = "8 GB"
// How many tasks a graph's queries are run by, at once, each on a copy of the
// store with a Neo4j of its own: the store is read-only, so its copies stay
// the same. The queries are dealt out to the tasks in turn; "all" is a task
// to each query. Each copy takes the room of the store where it is put: in
// memory with neo4j_work_dir on a RAM disk, on the work directory's disk
// without.
params.query_tasks = 1

include { stamp_graph_metadata } from './processes/00_build/stamp_graph_metadata'
include { ingest } from './processes/01_ingest/ingest'
include { build_ubergraph } from './processes/01_ingest/build_ubergraph'
include { build_equiv_groups } from './processes/01_ingest/build_equiv_groups'
include { assign_ids } from './processes/02_assign_ids/assign_ids'
include { merge_ingests } from './processes/03_merge/merge_ingests'
include { index } from './processes/04_index/index'
include { link } from './processes/05_link/link'
include { merge_graph_metadata_jsons } from './processes/05_link/merge_graph_metadata_jsons'
include { create_compressed_blobs } from './processes/06_create_neo_db/create_compressed_blobs'
include { prepare_postgres_blobs } from './processes/08_create_postgres/prepare_postgres_blobs'
include { prepare_neo } from './processes/06_create_neo_db/neo/prepare_neo'
include { create_neo_ids_csv } from './processes/06_create_neo_db/neo/create_neo_ids_csv'
include { create_neo } from './processes/06_create_neo_db/neo/create_neo'
include { package_neo } from './processes/06_create_neo_db/neo/package_neo'
include { prepare_postgres_edges } from './processes/08_create_postgres/prepare_postgres_edges'
include { prepare_postgres_autocomplete } from './processes/08_create_postgres/prepare_postgres_autocomplete'
include { prepare_postgres_mat_queries } from './processes/08_create_postgres/prepare_postgres_mat_queries'
include { prepare_postgres_nodes } from './processes/08_create_postgres/prepare_postgres_nodes'
include { create_postgres } from './processes/08_create_postgres/create_postgres'
include { populate_external_postgres } from './processes/08_create_postgres/populate_external_postgres'
include { load_external_queries } from './processes/08_create_postgres/load_external_queries'
include { package_queries } from './processes/08_create_postgres/package_queries'
include { package_postgres } from './processes/08_create_postgres/package_postgres'
include { materialise_queries } from './processes/07_run_queries/run_materialised_queries'
include { make_download_tables } from './processes/07_run_queries/make_download_tables'
include { link_results } from './processes/07_run_queries/link_results'
include { test_query_templates } from './processes/09_integration_tests/test_query_templates'
include { render_docs_pdf } from './processes/09_integration_tests/render_docs_pdf'
include { construct_release; publish_build } from './processes/10_package_release/construct_release'
include { package_release } from './processes/10_package_release/package_release'

workflow {

    def subgraph_names = params.subgraphs.tokenize(',')

    // out/BUILD says which build each graph in out/ is of. From here on the
    // files there are being replaced, so it goes until this run has finished
    // and writes it again (publish_build, the last step; also on a resume
    // that makes nothing anew): an update of the queries (queries.nf) refuses
    // an out/ without it rather than link one build's results by another's
    // files, or run queries into the results store while this run does.
    file("${params.out}/BUILD").delete()

    // Load all subgraph and datasource configurations
    def configs = [:]
    def resolved_paths = [:]
    subgraph_names.each { sg ->
        def sg_config = new JsonSlurper().parse(new File(params.grebi_home, "configs/subgraph_configs/${sg}.json"))
        def datasources = sg_config.datasource_configs.collect { ds -> new YamlSlurper().parse(new File(params.grebi_home, ds)) }
        def ontology_sets = (sg_config.ontology_sets ?: []).collect { os -> new YamlSlurper().parse(new File(params.grebi_home, os)) }
        def resolved = [:] + sg_config
        resolved.datasource_configs = datasources
        resolved.ontology_sets = ontology_sets
        def rpath = "${workflow.workDir}/resolved_${sg}_subgraph_config.json"
        new File(rpath).text = JsonOutput.prettyPrint(JsonOutput.toJson(resolved))
        configs[sg] = [sg_config: sg_config, datasources: datasources, ontology_sets: ontology_sets]
        resolved_paths[sg] = rpath
    }

    // Create channel of all datasource files, tagged with subgraph
    // Each item: [sg, file_listing, identifier_props, bytes_per_merged_file, input_file]
    // The file appears twice: as the absolute path in file_listing.filename,
    // which the ingest command uses, and as a path input, which is what makes
    // Nextflow's resume notice when the file's content changes (a val is
    // hashed as a string, so a changed file behind an unchanged path was
    // served from cache).
    datasource_files = Channel.from(
        subgraph_names.collectMany { sg ->
            def cfg = configs[sg]
            cfg.datasources.findAll { !it.from_ubergraph }.collectMany { ds ->
                ds.ingests.collectMany { ingest_spec ->
                    // A discovered manifest is authoritative: old cached files
                    // from withdrawn/reclassified studies must not be ingested.
                    def allowed_paths = null
                    if (ingest_spec.download_manifest) {
                        def manifest_file = new File("${params.downloads_path}/${sg}/${ingest_spec.download_manifest}")
                        if (!manifest_file.exists()) {
                            error "Missing ingest download manifest ${manifest_file} — has the download stage run for ${sg}?"
                        }
                        def entries = new JsonSlurper().parse(manifest_file)
                        if (!(entries instanceof List) || entries.isEmpty() ||
                            entries.any { !(it instanceof Map) || !(it.dest instanceof String) || !it.dest }) {
                            error "Empty/invalid ingest download manifest: ${manifest_file}"
                        }
                        // Normalise through file() so the comparison with files()
                        // results below is not defeated by e.g. a trailing slash
                        // in the configured downloads path.
                        allowed_paths = entries.collect { file("${params.downloads_path}/${sg}/${it.dest}").toString() } as Set
                        entries.findAll { !it.optional }.each { entry ->
                            def path = "${params.downloads_path}/${sg}/${entry.dest}"
                            if (!file(path).exists() || file(path).size() == 0) {
                                error "Missing/empty required download from ${manifest_file}: ${path}"
                            }
                        }
                    }
                    ingest_spec.globs.collectMany { glob ->
                        // files() returns a no-wildcard path even if it doesn't
                        // exist, so skip missing/empty inputs (e.g. optional
                        // sources that weren't downloaded).
                        files("${params.downloads_path}/${sg}/${glob}").findAll {
                            it.exists() && it.size() > 0 && (allowed_paths == null || allowed_paths.contains(it.toString()))
                        }.collect { f ->
                            [sg,
                             [datasource: ds, ingest: ingest_spec, filename: f.toString()],
                             cfg.sg_config.identifier_props,
                             cfg.sg_config.bytes_per_merged_file,
                             f]
                        }
                    }
                }
            }
        }
    )

    // === STEP 0: BUILD ONTOLOGY UBERGRAPHS ===
    // Each ontology_set is built by `om ubergraph` into one ubergraph.nq.gz.
    // Nextflow runs these (slow, reasoning-heavy) builds in parallel with the
    // normal datasource ingests below.
    ubergraph_sets = Channel.from(
        subgraph_names.collectMany { sg ->
            configs[sg].ontology_sets.collect { os -> [sg, os, params.grebi_home, params.downloads_path] }
        }
    )
    built_ubergraphs = build_ubergraph(ubergraph_sets)
    // built_ubergraphs: [sg, set_id, nq_path]

    // Feed the built ubergraph nq into the ingest step for the subgraph's
    // from_ubergraph datasources (Ontologies / .redundant / .nonredundant).
    ubergraph_files = built_ubergraphs.flatMap { sg, set_id, nq ->
        def cfg = configs[sg]
        cfg.datasources.findAll { it.from_ubergraph }.collectMany { ds ->
            ds.ingests.collect { ingest_spec ->
                [sg,
                 [datasource: ds, ingest: ingest_spec, filename: nq.toString()],
                 cfg.sg_config.identifier_props,
                 cfg.sg_config.bytes_per_merged_file,
                 nq]
            }
        }
    }

    // === STEP 1: INGEST ===
    ingest(datasource_files.mix(ubergraph_files))
    // ingest.out.nodes: [sg, ds_id, node_files]
    // ingest.out.identifiers: [sg, identifiers_file]

    // Gather identifiers per subgraph, combine with equiv group config
    equiv_config_ch = Channel.from(
        subgraph_names.collect { sg -> [sg, configs[sg].sg_config.additional_equivalence_groups] }
    )
    build_equiv_input = ingest.out.identifiers
        .groupTuple(by: 0)
        .combine(equiv_config_ch, by: 0)
    // → [sg, [ident_files...], additional_equiv_groups]

    groups = build_equiv_groups(build_equiv_input)
    // groups: [sg, groups.txt]

    // === STEP 2: ASSIGN IDS ===
    // Flatten nodes to per-file tuples: [sg, ds_id, single_file]
    nodes_flat = ingest.out.nodes.flatMap { sg, ds_id, node_files ->
        def fs = (node_files instanceof List ? node_files : [node_files])
        fs.collect { f -> [sg, ds_id, f] }
    }

    // Combine with groups and config
    assign_config_ch = Channel.from(
        subgraph_names.collect { sg ->
            [sg, configs[sg].sg_config.identifier_props, configs[sg].sg_config.type_superclasses]
        }
    )
    assign_input = nodes_flat
        .combine(groups, by: 0)
        .combine(assign_config_ch, by: 0)
    // → [sg, ds_id, file, groups.txt, identifier_props, type_superclasses]

    assigned = assign_ids(assign_input)
    // assigned: [sg, ds_name, assigned_file]

    // === STEP 3: MERGE ===
    // Collect assigned per subgraph, reconstruct as list of [ds_name, file] pairs
    assigned_grouped = assigned
        .map { sg, ds_name, f -> [sg, [ds_name, f]] }
        .groupTuple(by: 0)
        .map { sg, assigned_files -> [sg, sortAssignedEntries(assigned_files)] }
    // → [sg, [[ds1, f1], [ds2, f2], ...]]

    merge_config_ch = Channel.from(
        subgraph_names.collect { sg ->
            [sg, configs[sg].sg_config.exclude_props,
             configs[sg].sg_config.prioritise_datasources,
             configs[sg].sg_config.bytes_per_merged_file]
        }
    )
    merge_input = assigned_grouped
        .combine(merge_config_ch, by: 0)
    // → [sg, [[ds1,f1],...], exclude_props, prioritise_ds, bytes_per_merged]

    merged = merge_ingests(merge_input)
    // merged: [sg, [merged.jsonl.*]]

    // === STEP 4: INDEX ===
    index_config_ch = Channel.from(
        subgraph_names.collect { sg -> [sg, resolved_paths[sg]] }
    )
    index_input = merged
        .map { sg, merge_files -> [sg, sortPaths(merge_files)] }
        .combine(index_config_ch, by: 0)
    // → [sg, merged_files, config_path]

    indexed = index(index_input)
    // indexed.entity_metadata_jsonl: [sg, entity_metadata.jsonl]
    // indexed.graph_metadata_json: [sg, graph_metadata.json]
    // indexed.names_txt: [sg, names.txt]
    // indexed.ids_txt: [sg, ids_sg.txt]

    // === STEP 5: LINK ===
    // Flatten merged files to per-file tuples for scattered processing
    merged_flat = merged.flatMap { sg, merge_files ->
        sortPaths(merge_files).collect { f -> [sg, mergedShardId(f), f] }
    }

    // Per-subgraph exclude config
    link_config_ch = Channel.from(
        subgraph_names.collect { sg ->
            def cfg = configs[sg].sg_config
            [sg, cfg.exclude_edges + cfg.identifier_props,
             cfg.exclude_self_referential_edges + cfg.identifier_props]
        }
    )

    // Combine all per-subgraph context with each merged file
    link_input = merged_flat
        .combine(indexed.entity_metadata_jsonl, by: 0)
        .combine(indexed.graph_metadata_json, by: 0)
        .combine(link_config_ch, by: 0)
        .combine(groups, by: 0)
    // → [sg, shard_id, merged_file, entity_meta, graph_meta, exclude, exclude_self_ref, groups]

    link(link_input)
    // link.out.nodes: [sg, linked_nodes_file]
    // link.out.edges: [sg, linked_edges_file]
    // link.out.linked_summary: [sg, linked_summary_file]

    // Merge graph metadata (per-subgraph gather)
    graph_metas_for_merge = indexed.graph_metadata_json
        .mix(link.out.linked_summary.map { sg, shard_id, summary -> [sg, summary] })
        .groupTuple(by: 0)
        .map { sg, meta_files -> [sg, sortPaths(meta_files), "${params.downloads_path}/${sg}"] }
    // → [sg, [graph_meta, summary1, ...], downloads_path_for_sg]

    merge_graph_metadata_jsons(graph_metas_for_merge)
    // → [sg, merged_metadata.json]

    // === STEP 6: CREATE DATABASES ===

    // Compressed blobs (per-shard, then converted to PG COPY BINARY)
    compressed_blobs = create_compressed_blobs(
        link.out.nodes
            .map { sg, shard_id, f -> [sg, "nodes", shard_id, f] }
            .mix(link.out.edges.map { sg, shard_id, f -> [sg, "edges", shard_id, f] })
    )
    // compressed_blobs: [sg, blob_kind, shard_id, blob_file]

    postgres_blobs = prepare_postgres_blobs(compressed_blobs)
    // postgres_blobs.blobs_pgbin: [sg, blob_kind, shard_id, pgbin_file]

    // Neo4j (per-subgraph)
    // Pair nodes+edges from the same merged shard using stable keys
    link_nodes_edges = link.out.nodes
        .join(link.out.edges, by: [0, 1])
        .map { sg, shard_id, nodes, edges -> [sg, shard_id, nodes, edges] }

    prepare_neo_input = link_nodes_edges
        .combine(indexed.graph_metadata_json, by: 0)
        .map { sg, shard_id, nodes, edges, graph_meta -> [sg, shard_id, graph_meta, nodes, edges] }
    // → [sg, shard_id, graph_meta, nodes, edges]

    prepare_neo(prepare_neo_input)

    ids_csv = create_neo_ids_csv(indexed.ids_txt)

    // Collect all neo CSVs per subgraph
    neo_csvs_per_sg = prepare_neo.out.nodes
        .map { sg, shard_id, f -> [sg, f] }
        .mix(prepare_neo.out.edges.map { sg, shard_id, f -> [sg, f] })
        .mix(prepare_neo.out.id_edges.map { sg, shard_id, f -> [sg, f] })
        .mix(ids_csv)
        .groupTuple(by: 0)
        .map { sg, neo_inputs -> [sg, sortPaths(neo_inputs)] }
    // → [sg, [csv1, csv2, ...]]

    // The store, and with it the identity of the graph's build (see create_neo)
    create_neo(neo_csvs_per_sg, Channel.value(params.neo_mem), Channel.value(params.dataload_home))
    neo_db = create_neo.out.db
    // neo_db: [sg, sg_neo4j/]   (with a BUILD file)
    builds = create_neo.out.build
    // builds: [sg, sg_build.json]

    // The graph's metadata with its build: what the database and the release carry.
    stamp_graph_metadata(
        merge_graph_metadata_jsons.out.join(builds),
        Channel.value(params.dataload_home),
        Channel.value(params.out)
    )
    // → [sg, sg_metadata.json]

    // === STEP 7: RUN QUERIES (per-subgraph) ===
    // What the results store lacks of each graph's queries is run, and the
    // manifest of them all is read from the store (see materialise_queries):
    // the store says what has been run, not Nextflow's cache.
    queries_input = neo_db
        .join(builds)
        .map { sg, neo, build_json -> [sg, neo, build_json, file(params.query_yamls_path), ""] }
    // → [sg, neo_dir, build.json, query_yamls_path, only]; a dataload materialises
    // every query: what it packs and loads is the whole of a build's queries

    file(params.query_store).mkdirs()
    materialise_queries(
        queries_input,
        Channel.value(file(params.query_store)),
        Channel.value(params.neo_query_mem),
        Channel.value(params.dataload_home),
        Channel.value(params.out)
    )
    // .metadata: [sg, queries.json]
    // .manifest: [sg, manifest.json]

    // One item per query, from the manifest: where its results and metadata
    // are in the store. The store's paths are the same from run to run, so
    // what follows (linking, the table files, the Postgres tables) is cached
    // for every query that did not change.
    query_files = materialise_queries.out.manifest
        .flatMap { sg, manifest ->
            new JsonSlurper().parseText(manifest.text).collect { q -> [sg, q.id, file(q.results), file(q.metadata)] }
        }
    // → [sg, query_id, results.jsonl, metadata.json]

    // The tables people download
    make_download_tables(query_files, Channel.value(params.out))

    // link_results needs [sg, query_id, results_file, entity_metadata, groups]
    link_results_input = query_files
        .map { sg, query_id, results, meta -> [sg, query_id, results] }
        .combine(indexed.entity_metadata_jsonl, by: 0)
        .combine(groups, by: 0)

    linked_results = link_results(link_results_input)
    // linked_results: [sg, query_id, linked_results.jsonl]

    // === STEP 8: PREPARE AUTOCOMPLETE + MATERIALISED QUERY DATA FOR POSTGRES ===
    prepare_postgres_autocomplete(indexed.names_txt)
    // autocomplete_pgbin: [sg, autocomplete_pgbin]

    // Pair each query's linked results with its metadata json
    prepare_mat_queries_input = linked_results
        .join(query_files.map { sg, query_id, results, meta -> [sg, query_id, meta] }, by: [0, 1])
    // → [sg, query_id, linked_results.jsonl, metadata.json]

    prepare_postgres_mat_queries(prepare_mat_queries_input)
    // → [sg, query_id, [matq_{sg}_{qid}.pgbin, .columns, .indexes, .json]]

    // === STEP 8b: CREATE POSTGRESQL (cross-subgraph) ===
    // Pair edges with graph metadata for prepare_postgres_edges
    pg_edges_input = link.out.edges
        .combine(indexed.graph_metadata_json, by: 0)
    // → [sg, shard_id, edges_file, graph_meta]

    prepare_postgres_edges(pg_edges_input)

    // Pair nodes with merged graph metadata (has all embedding models)
    pg_nodes_input = link.out.nodes
        .combine(merge_graph_metadata_jsons.out, by: 0)
    // → [sg, shard_id, nodes_file, merged_graph_metadata]

    prepare_postgres_nodes(pg_nodes_input)

    // Strip subgraph tags and collect ALL files for cross-subgraph postgres
    all_edges_pgbins = prepare_postgres_edges.out.edges_pgbin
        .map { sg, shard_id, f -> f }
        .collect()
        .map { files -> sortPaths(files) }
    all_edges_cols = prepare_postgres_edges.out.columns
        .map { sg, shard_id, f -> f }
        .collect()
        .map { files -> sortPaths(files) }
    all_nodes_pgbins = prepare_postgres_nodes.out.nodes_pgbin
        .map { sg, shard_id, f -> f }
        .collect()
        .map { files -> sortPaths(files) }
    all_nodes_cols = prepare_postgres_nodes.out.columns
        .map { sg, shard_id, f -> f }
        .collect()
        .map { files -> sortPaths(files) }
    all_blobs_pgbins = postgres_blobs.blobs_pgbin
        .map { sg, blob_kind, shard_id, f -> f }
        .collect()
        .map { files -> sortPaths(files) }
    all_autocomplete_pgbins = prepare_postgres_autocomplete.out.autocomplete_pgbin
        .map { sg, f -> f }
        .collect()
        .map { files -> sortPaths(files) }
    all_metadata_jsons = stamp_graph_metadata.out
        .map { sg, meta -> meta }
        .collect()
        .map { files -> sortPaths(files) }
    // Every query table of every graph: four files each, named after the
    // table. A graph may have none, so the list may be empty.
    all_query_tables = prepare_postgres_mat_queries.out
        .flatMap { sg, query_id, files -> files }
        .collect()
        .ifEmpty([])
        .map { files -> sortPaths(files) }

    // create_postgres always runs (produces the packaged release artifact):
    // the base only. The query tables are not its inputs, so a changed query
    // does not build the database again.
    postgres_db = create_postgres(
        all_edges_pgbins, all_edges_cols,
        all_nodes_pgbins, all_nodes_cols,
        all_blobs_pgbins,
        all_autocomplete_pgbins,
        all_metadata_jsons
    )

    // The query tables and the templates, packed beside the release
    // The templates directory is passed twice: as a path (staged for the
    // script) and as a content fingerprint (see dirFingerprint), so that an
    // edited template is packed again on resume.
    package_queries(
        all_query_tables,
        Channel.fromPath("${params.grebi_home}/query_templates"),
        Channel.value(dirFingerprint(params.query_yamls_path)),
        Channel.value(params.out)
    )
    queries_tgz = package_queries.out.archive

    // populate_external_postgres is optional, runs in addition to create_postgres:
    // the base, and then the query tables, each swapped into place
    if (params.external_postgres) {
        populate_external_postgres(
            all_edges_pgbins, all_edges_cols,
            all_nodes_pgbins, all_nodes_cols,
            all_blobs_pgbins,
            all_autocomplete_pgbins,
            all_metadata_jsons
        )
        load_external_queries(
            all_query_tables,
            populate_external_postgres.out.map { it.toString() }
        )
    }

    // === PACKAGE OUTPUTS ===
    neo_tgz = package_neo(neo_db, Channel.value(params.out))
    if (params.package_postgres) {
        package_postgres(postgres_db, Channel.value(params.out))
    }

    // === CONSTRUCT & PACKAGE RELEASE ===
    construct_release(
        neo_db.map { sg, neo -> neo }.collect(),
        postgres_db,
        stamp_graph_metadata.out.map { sg, meta -> meta }.collect(),
        builds.map { sg, build_json -> build_json }.collect().map { files -> sortPaths(files) },
        Channel.value(params.subgraphs),
        Channel.value(params.out),
        Channel.value(params.docker_image),
        Channel.value(params.dataload_home)
    )
    release_dir = construct_release.out.release

    release_tgz = package_release(
        release_dir,
        Channel.value(params.out)
    )

    // === RUN INTEGRATION TESTS ===
    // With an external Postgres the tests run materialised-only against it (see
    // test_query_templates.nf), so they must wait for its queries to be loaded.
    external_done = params.external_postgres
        ? load_external_queries.out.map { it.toString() }
        : Channel.value('none')
    test_query_templates(
        release_tgz,
        queries_tgz,
        Channel.value(dirFingerprint("${params.grebi_home}/tests/expected_output")),
        external_done,
        Channel.value(params.external_postgres),
        Channel.value(params.subgraphs),
        Channel.value(params.out),
        Channel.value(params.export_snapshots),
        Channel.value(params.make_docs),
        Channel.value(params.grebi_home),
        Channel.value(params.integration_neo_heap),
        Channel.value(params.integration_pg_shared_buffers),
        Channel.value(params.integration_pg_work_mem),
        Channel.value(params.integration_pg_maintenance_work_mem),
        Channel.value(params.integration_pg_max_wal_size)
    )

    // === out/BUILD, LAST ===
    // When the tests have passed and each store is packed: an update of the
    // queries takes an out/ with a BUILD file for a finished build.
    publish_build(
        construct_release.out.build,
        test_query_templates.out.log.combine(neo_tgz.collect()).map { true },
        Channel.value(params.out)
    )

    // === RENDER DOCS PDF ===
    // Only fires when --make_docs produced grebi-docs.html. Runs in the
    // upstream puppeteer image so chromium stays out of the GrEBI images.
    render_docs_pdf(
        test_query_templates.out.docs_html,
        Channel.fromPath("${params.grebi_home}/webapp/render_pdf.mjs"),
        Channel.value(params.out)
    )
}

// Utility functions
def buildAddEquivGroupArgs(equivGroups) {
    def res = ""
    equivGroups.each { arg -> res += "--add-group ${arg.iterator().join(",")} " }
    return res
}

def buildMergeArgs(assigned) {
    def res = ""
    sortAssignedEntries(assigned).each { a ->
        res += "${a[0]}:${a[1]} "
    }
    return res
}

def sortAssignedEntries(assigned) {
    def entries = assigned instanceof List ? assigned : [assigned]
    // toSorted returns a new list; an in-place .sort mutates the Nextflow-owned
    // channel list, which is shared across parallel operators and triggers a
    // ConcurrentModificationException.
    entries.toSorted { a, b ->
        def left = "${a[0]}\u0000${a[1]}"
        def right = "${b[0]}\u0000${b[1]}"
        left <=> right
    }
}

def sortPaths(paths) {
    def values = paths instanceof List ? paths : [paths]
    // Non-mutating sort: see sortAssignedEntries — avoids mutating the shared
    // Nextflow channel list (ConcurrentModificationException under parallelism).
    values.toSorted { a, b -> basename(a.toString()) <=> basename(b.toString()) }
}

def mergedShardId(pathLike) {
    def name = basename(pathLike.toString())
    if (!name.startsWith("merged.jsonl.")) {
        throw new IllegalArgumentException("Unexpected merged shard filename: ${name}")
    }
    name.substring("merged.jsonl.".length())
}

def basename(filename) {
    return new File(filename).name
}

// A content fingerprint of every file under a directory, used as a val input
// where a process reads a directory: Nextflow hashes a directory input by its
// path alone, so an added or edited file inside it (a query template, an
// expected snapshot) never invalidated the task on resume.
def dirFingerprint(dir) {
    def root = new File(dir.toString())
    if (!root.isDirectory()) {
        return "absent"
    }
    def md = java.security.MessageDigest.getInstance("MD5")
    def files = []
    root.eachFileRecurse(groovy.io.FileType.FILES) { f -> files << f }
    files.sort { it.path }.each { f ->
        md.update(root.toPath().relativize(f.toPath()).toString().bytes)
        md.update(f.bytes)
    }
    return md.digest().encodeHex().toString()
}
