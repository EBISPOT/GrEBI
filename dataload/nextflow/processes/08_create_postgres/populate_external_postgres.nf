// The base of the external database (see create_postgres); its query tables
// are loaded by load_external_queries, which a changed query reruns alone.
process populate_external_postgres {
    cache "lenient"
    memory "32 GB"
    time "48h"
    cpus "8"

    input:
    path(edges_pgbins)
    path(edges_columns)
    path(nodes_pgbins)
    path(nodes_columns)
    path(blobs_pgbins)
    path(autocomplete_pgbins)
    path(metadata_jsons)

    output:
    path("postgres_external_done")

    script:
    """
    python3 ${projectDir}/processes/08_create_postgres/populate_external_postgres.py --parallel-workers ${params.pg_parallel_workers} ${params.external_pg_maintenance_work_mem ? '--maintenance-work-mem ' + params.external_pg_maintenance_work_mem : ''}
    """
}
