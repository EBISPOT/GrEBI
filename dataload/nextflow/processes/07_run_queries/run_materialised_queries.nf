// The materialised queries of a graph, run into the results store
// (07_run_queries/run_queries.dockerpy). The store, not Nextflow's cache, is
// what says a query has been run: it is outside every task directory, a query
// is kept there as it finishes, and an update of the queries between
// dataloads (queries.nf) changes it too. So none of these steps is ever served
// from cache. Each run asks the store what it lacks, runs that, and reads the
// manifest of what was asked for from the store again:
//
//   queries_to_run             which of the queries asked for the store lacks
//   run_materialised_queries   run those; only for a graph that lacks some
//   query_manifest             where each query asked for is in the store
//
// A query whose hash the store holds is not run again, so an edited template
// costs its own query and a failure costs the query that failed: the run
// reports every failure at the end, and the next attempt runs only those.
//
// A graph's queries can be run by several tasks at once (params.query_tasks),
// on as many machines: the Neo4j store is read-only, so each task runs its
// share on a copy of it, which it can be told to put on a RAM disk
// (params.neo4j_work_dir).

// Which of the queries asked for the store lacks. It reads the templates and
// the store and starts nothing.
process queries_to_run {
    cache false
    memory "4 GB"
    time "1h"

    input:
    // only: query ids to keep the run to, comma-separated; empty for all of them
    tuple val(subgraph), path(build_json), path(query_yamls_path), val(only)
    // The results store. It is an input so that the container has it mounted.
    path(query_store)
    val(dataload_home)

    output:
    tuple val(subgraph), path("to_run.txt")

    script:
    """
    #!/usr/bin/env bash
    set -Eeuo pipefail
    export GREBI_SUBGRAPH=${subgraph}
    python3 ${dataload_home}/07_run_queries/run_queries.dockerpy ${query_yamls_path} \
        --store \$(readlink -f ${query_store}) --build ${build_json} \
        ${only ? "--only ${only}" : ""} --missing > to_run.txt
    echo "${subgraph}: to run: \$(cat to_run.txt)"
    """
}

// Run queries the store lacks, each into the store as it finishes: all of a
// graph's, or the share of one of the tasks they are dealt out to.
process run_materialised_queries {
    cache false
    memory "8 GB"
    time "48h"
    cpus "4"

    input:
    // to_run: the query ids to run, comma-separated
    tuple val(subgraph), path(neo_db), path(build_json), path(query_yamls_path), val(to_run)
    // The results store: the task writes to it.
    path(query_store)
    val(neo_query_mem)
    val(dataload_home)

    output:
    tuple val(subgraph), path("queries_run.txt")

    script:
    """
    #!/usr/bin/env bash
    set -Eeuo pipefail
    # The store as it is, not copied: Neo4j is started on a copy the runner
    # makes (the store is another task's output, or other tasks are reading
    # it), unless the store is this run's alone to run Neo4j on.
    export NEO4J_HOME=\$(readlink -f ${neo_db})
    export GREBI_SUBGRAPH=${subgraph}
    export NEO_MEM=${neo_query_mem}
    export GREBI_NEO4J_IN_PLACE=${params.neo4j_in_place && !params.neo4j_work_dir && (params.query_tasks as int) <= 1}
    export GREBI_NEO4J_WORK_DIR=${params.neo4j_work_dir}
    export GREBI_NEO4J_PAGECACHE=${params.neo_query_pagecache}
    PYTHONUNBUFFERED=true python3 ${dataload_home}/07_run_queries/run_queries.dockerpy ${query_yamls_path} \
        --store \$(readlink -f ${query_store}) \
        --build ${build_json} \
        --out query_results --only ${to_run}
    echo "${to_run}" > queries_run.txt
    """
}

// Where each query asked for is in the store, and the list of the graph's
// queries that a release publishes.
process query_manifest {
    cache false
    memory "4 GB"
    time "1h"

    input:
    tuple val(subgraph), path(build_json), path(query_yamls_path), val(only)
    path(query_store)
    val(dataload_home)
    val(out_dir)

    // Published under the graph: two graphs materialise the same templates,
    // and side by side in one directory the second overwrote the first.
    publishDir "${out_dir}/query_results/${subgraph}", overwrite: true, pattern: "query_results/queries.json", saveAs: { f -> f.replaceFirst('^query_results/', '') }

    output:
    tuple val(subgraph), path("query_results/queries.json"), emit: metadata
    tuple val(subgraph), path("query_results/manifest.json"), emit: manifest

    script:
    """
    #!/usr/bin/env bash
    set -Eeuo pipefail
    export GREBI_SUBGRAPH=${subgraph}
    python3 ${dataload_home}/07_run_queries/run_queries.dockerpy ${query_yamls_path} \
        --store \$(readlink -f ${query_store}) --build ${build_json} \
        ${only ? "--only ${only}" : ""} --out query_results --manifest-only
    """
}

workflow materialise_queries {
    take:
    graphs          // [sg, neo_dir, build.json, query_yamls_path, only]
    query_store     // the results store
    neo_query_mem
    dataload_home
    out_dir

    main:
    asked = graphs.map { sg, neo, build_json, templates, only -> [sg, build_json, templates, only] }

    queries_to_run(asked, query_store, dataload_home)
    to_run = queries_to_run.out.map { sg, f -> [sg, f.text.trim()] }
    // → [sg, "id,id"]; empty when the store has everything asked for

    // The queries to run are dealt out in turn to as many tasks as were asked
    // for, or as there are queries. The key says how many tasks a graph has,
    // so that the graph goes on as soon as the last of them is done.
    def tasks = Math.max(1, params.query_tasks as int)
    run_materialised_queries(
        graphs
            .join(to_run)
            .filter { sg, neo, build_json, templates, only, ids -> ids }
            .flatMap { sg, neo, build_json, templates, only, ids ->
                def queries = ids.tokenize(',')
                def n = Math.min(tasks, queries.size())
                (0..<n).collect { task ->
                    def share = (task..<queries.size()).step(n).collect { queries[it] }
                    [groupKey(sg, n), neo, build_json, templates, share.join(',')]
                }
            },
        query_store,
        neo_query_mem,
        dataload_home
    )

    // Each graph once: when its queries have run, or at once if it had none to run
    ready = run_materialised_queries.out.groupTuple().map { sg, files -> [sg.getGroupTarget()] }
        .mix(to_run.filter { sg, ids -> !ids }.map { sg, ids -> [sg] })

    query_manifest(ready.join(asked), query_store, dataload_home, out_dir)

    emit:
    manifest = query_manifest.out.manifest      // [sg, manifest.json]
    metadata = query_manifest.out.metadata      // [sg, queries.json]
}
