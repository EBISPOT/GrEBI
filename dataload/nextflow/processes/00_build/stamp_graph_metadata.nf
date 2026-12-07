// A graph's metadata with the build it is of: the document the database and
// the release carry. The materialised queries are no part of it: they are
// rows of graph_queries, loaded with the query tables, so that a query can
// change without the graph's metadata, and the database built from it, being
// made again.
process stamp_graph_metadata {
    cache "lenient"
    memory "8 GB"
    time "1h"

    input:
    tuple val(subgraph), path(graph_metadata_json), path(build_json)
    val(dataload_home)
    val(out_dir)

    publishDir "${out_dir}", overwrite: true

    output:
    tuple val(subgraph), path("${subgraph}_metadata.json")

    script:
    """
    #!/usr/bin/env bash
    set -Eeuo pipefail
    python3 ${dataload_home}/scripts/build_id.py stamp-metadata ${build_json} ${graph_metadata_json} \
        > ${subgraph}_metadata.json
    """
}
