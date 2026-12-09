// The Neo4j store of a graph, and with it the identity of the graph's build
// (dataload/scripts/build_id.py): the hash of this task, which is what
// Nextflow decides by whether the store is made again. A -resume that finds
// the store made keeps the build; a store made again, in the same session or
// another, is another build. Query results name nodes by the ids of the build
// they were run on, so everything made from the graph carries this identity
// (the BUILD file in the store, the graph's metadata, each query's metadata,
// the release), and query tables go only to a database of the same build.
process create_neo {
    cache "lenient"
    memory "4 GB" 
    time "48h"
    cpus "4"

    input:
    tuple val(subgraph), path(neo_inputs)
    val(neo_mem)
    val(dataload_home)

    output:
    tuple val(subgraph), path("${subgraph}_neo4j"), emit: db
    tuple val(subgraph), path("${subgraph}_build.json"), emit: build

    script:
    """
    #!/usr/bin/env bash
    set -Eeuo pipefail
    # The task's hash is its work directory: <work>/ab/cdef...
    TASK_DIR="\${NXF_TASK_WORKDIR:-\$PWD}"
    BUILD_ID="\$(basename "\$(dirname "\$TASK_DIR")")\$(basename "\$TASK_DIR")"
    if ! [[ "\$BUILD_ID" =~ ^[0-9a-f]{32}\$ ]]; then
        echo "ERROR: \$TASK_DIR is not a Nextflow task directory: cannot tell the build's identity from it" >&2
        exit 1
    fi
    python3 ${dataload_home}/scripts/build_id.py new --id "\$BUILD_ID" --session-id ${workflow.sessionId} \
        -o ${subgraph}_build.json
    cat ${subgraph}_build.json

    cp -r /opt/neo4j ${subgraph}_neo4j
    export NEO4J_HOME=\$(pwd)/${subgraph}_neo4j
    export NEO4J_db_recovery_fail_on_missing_files=false
    # whether the store is made smaller and read-only once it is imported, and
    # whether Neo4j checks the whole of it once it is made (see neo4j_import.sh)
    export GREBI_NEO4J_OPTIMISE=${params.neo4j_optimise}
    export GREBI_NEO4J_CHECK=${params.neo4j_check}
    bash /opt/grebi_dataload/06_create_neo_db/neo4j_import.sh ${neo_mem}
    cp ${subgraph}_build.json ${subgraph}_neo4j/BUILD
    """
}
