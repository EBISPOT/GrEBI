process prepare_postgres_mat_queries {
    cache "lenient"
    memory "4 GB"
    time "2h"

    // Kept with the build: an update of the queries between dataloads packs
    // the tables it did not change from here (queries.nf).
    publishDir "${params.out}/query_tables/${subgraph}", overwrite: true, mode: params.kept_publish_mode

    input:
    tuple val(subgraph), val(query_id), path(linked_results_jsonl), path(query_metadata_json)

    output:
    // A query table as the loader takes it: four files named after the table.
    tuple val(subgraph), val(query_id), path("matq_*.{pgbin,columns,indexes,json}")

    script:
    """
    #!/usr/bin/env bash
    set -Eeuo pipefail

    # The query metadata names the storage table (matq_{sg}_{query}) and its
    # typed columns; the writer derives the physical schema and emits the
    # pgbin plus .columns/.indexes DDL sidecars, all named after the table.
    grebi_make_postgres_mat_queries --in-metadata-json ${query_metadata_json} \
        < ${linked_results_jsonl}

    # The metadata travels with the table under the table's name: it says
    # which query, graph and build the rows are of, which is what the loader
    # checks before it lets the table in, and what it records in graph_queries.
    table=\$(basename matq_*.pgbin .pgbin)
    cp ${query_metadata_json} "\$table.json"
    """
}
