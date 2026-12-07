// The query tables of this build into the external database, after its base:
// each is built under a temporary name and swapped into place with its row of
// graph_queries (load_postgres.py queries), and the tables of queries that no
// longer exist are dropped. A changed query reruns this and not the base.
process load_external_queries {
    cache "lenient"
    memory "32 GB"
    time "48h"
    cpus "8"

    input:
    path(query_table_files)
    // ordering only: the base must be in before its queries
    val(base_done)

    output:
    path("postgres_external_queries_done")

    script:
    """
    #!/usr/bin/env bash
    set -Eeuo pipefail
    # --graphs: every graph of this dataload is pruned, one left without queries too
    python3 ${projectDir}/processes/08_create_postgres/load_postgres.py queries --prune --graphs ${params.subgraphs} \
        --parallel-workers ${params.pg_parallel_workers} ${params.external_pg_maintenance_work_mem ? '--maintenance-work-mem ' + params.external_pg_maintenance_work_mem : ''}
    mkdir -p postgres_external_queries_done
    date > postgres_external_queries_done/status.txt
    """
}
