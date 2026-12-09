
nextflow.enable.dsl=2

// An update of the materialised queries between dataloads: the new and
// changed query templates are run on the Neo4j store of the build the database
// is of, their results linked, made into table files and Postgres tables, and
// loaded, each swapped into the place of the table it replaces. Nothing of the
// graph is touched: not its node, edge or blob tables, nor the stores.
//
// It needs, of the build (the dataload leaves them in its out/ directory):
//   out/BUILD, which says the files there are of the database's build;
//   the Neo4j stores, as archives ({sg}_neo4j.tar.xz) or already unpacked;
//   out/linking/{sg}/entity_metadata.jsonl and groups.txt;
//   out/query_tables, the tables it will not change, to pack them again;
//   the results store, where queries already run are found;
// and the database: the server the PG* variables point at, or with
// --postgres_data the data directory of an unpacked release.
//
//   nextflow queries.nf -c <config> --dry_run true      what would be done
//   nextflow queries.nf -c <config>                     do it
//   nextflow queries.nf -c <config> --only_queries a,b  only these queries

import groovy.json.JsonSlurper

// The parameters come before the includes: a module sees the parameters as
// they are when it is included, and the processes read some of them.
params.out = "$GREBI_OUT_DIR"
params.subgraphs = "$GREBI_SUBGRAPHS"
params.query_yamls_path = "$GREBI_QUERY_YAMLS_PATH"
params.dataload_home = "$GREBI_DATALOAD_HOME"
params.grebi_home = "$GREBI_HOME"
params.query_store = "${params.out}/query_store"
params.linking = "${params.out}/linking"
// where the Neo4j archives of the build are, and where its stores are kept unpacked
params.neo_archives = params.out
params.neo_stores = "${params.out}/neo_stores"
// a PostgreSQL data directory to run the database from; empty for the server of PG*
params.postgres_data = ""
// when that is the database of a stack (an unpacked release): its queries/tables,
// which the stack must have loaded before its database is updated
params.stack_queries = ""
// query ids to keep the update to (comma-separated); empty for every new and changed one
params.only_queries = ""
// only say what would be done
params.dry_run = false
// the API serving the database, to check that it serves what was loaded; empty to check the rows only
params.api_url = ""
// where the API reads its templates from; empty to leave them
params.templates_dest = ""
params.neo_query_mem = "140g"
// The kept store is this workflow's to run Neo4j on. It is run on copies all
// the same when a place for them is given (neo4j_work_dir) or the queries are
// run by several tasks (query_tasks).
params.neo4j_in_place = true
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
params.kept_publish_mode = "copy"
params.pg_parallel_workers = 2
params.external_pg_maintenance_work_mem = "1GB"

include { materialise_queries } from './processes/07_run_queries/run_materialised_queries'
include { make_download_tables } from './processes/07_run_queries/make_download_tables'
include { link_results } from './processes/07_run_queries/link_results'
include { prepare_postgres_mat_queries } from './processes/08_create_postgres/prepare_postgres_mat_queries'
include { plan_queries; unpack_neo; load_queries; package_updated_queries; update_templates; check_queries } from './processes/11_update_queries/update_queries'

workflow {

    def templates = file(params.query_yamls_path)
    file(params.query_store).mkdirs()
    file(params.neo_stores).mkdirs()

    // === PLAN ===
    plan_queries(
        Channel.value(templates),
        Channel.value(params.subgraphs),
        Channel.value(params.only_queries),
        Channel.value(file(params.neo_stores)),
        Channel.value(params.neo_archives),
        Channel.value(params.postgres_data),
        Channel.value(params.stack_queries),
        Channel.value(params.dataload_home),
        Channel.value(params.out)
    )
    plan = plan_queries.out.plan
    plan_queries.out.summary.view { "\n" + it }

    if (!params.dry_run) {

        // One item per graph that has queries to run: [sg, "id,id", build id]
        to_run = plan.flatMap { p ->
            def planned = new JsonSlurper().parseText(p.text)
            planned.to_run.findAll { sg, ids -> ids }.collect { sg, ids -> [sg, ids.join(','), planned.graphs[sg].build.id] }
        }

        // === THE NEO4J STORE OF THE BUILD ===
        unpack_neo(
            to_run.map { sg, ids, build -> [sg, build, "${params.neo_archives}/${sg}_neo4j.tar.xz"] },
            Channel.value(file(params.neo_stores))
        )
        // → [sg, store directory]

        // === RUN THE PLANNED QUERIES ===
        // Those of them the results store lacks (see materialise_queries)
        queries_input = unpack_neo.out
            .join(to_run.map { sg, ids, build -> [sg, ids] })
            .map { sg, store, ids -> [sg, file(store), file("${store}/BUILD"), templates, ids] }
        materialise_queries(
            queries_input,
            Channel.value(file(params.query_store)),
            Channel.value(params.neo_query_mem),
            Channel.value(params.dataload_home),
            Channel.value(params.out)
        )

        query_files = materialise_queries.out.manifest
            .flatMap { sg, manifest ->
                new JsonSlurper().parseText(manifest.text).collect { q -> [sg, q.id, file(q.results), file(q.metadata)] }
            }
        // → [sg, query_id, results.jsonl, metadata.json]

        // === THE TABLE FILES, THE LINKED RESULTS AND THE POSTGRES TABLES ===
        make_download_tables(query_files, Channel.value(params.out))

        linked_results = link_results(
            query_files.map { sg, query_id, results, meta ->
                [sg, query_id, results, file("${params.linking}/${sg}/entity_metadata.jsonl"), file("${params.linking}/${sg}/groups.txt")]
            }
        )

        prepare_postgres_mat_queries(
            linked_results.join(query_files.map { sg, query_id, results, meta -> [sg, query_id, meta] }, by: [0, 1])
        )
        new_tables = prepare_postgres_mat_queries.out
            .flatMap { sg, query_id, files -> files }
            .collect()
            .ifEmpty([])

        // === LOAD, SERVE, CHECK ===
        load_queries(new_tables, plan, Channel.value(params.postgres_data))

        package_updated_queries(
            new_tables,
            plan,
            Channel.value(templates),
            Channel.value(file(params.out))
        )

        update_templates(
            Channel.value(templates),
            Channel.value(params.templates_dest),
            load_queries.out.map { it.toString() }
        )

        check_queries(
            plan,
            Channel.value(templates),
            Channel.value(params.postgres_data),
            Channel.value(params.api_url),
            Channel.value(params.dataload_home),
            update_templates.out
        )
    }
}
