// The steps of queries.nf that the dataload does not have: the plan of an
// update of the queries, the Neo4j store it runs on, the load of what it made,
// the repacking of queries.tar.xz, the templates the API serves from, and the
// check of what was loaded. The steps between (running the queries, linking,
// the table files, the Postgres tables) are the dataload's own processes.

// Which queries are new, changed, unchanged and removed, from the templates
// and the database's graph_queries (07_run_queries/plan_queries.py). It reads
// the database, which is no input, so it is never served from cache.
process plan_queries {
    cache false
    memory "4 GB"
    time "1h"

    input:
    path(query_yamls_path)
    val(subgraphs)
    val(only)
    path(neo_stores)
    val(neo_archives)
    val(postgres_data)
    // the queries/tables of the stack whose database this is, if it is a stack's
    val(stack_queries)
    val(dataload_home)
    val(out_dir)

    publishDir "${out_dir}", overwrite: true, pattern: "queries_plan.json"

    output:
    path("queries_plan.json"), emit: plan
    stdout emit: summary

    script:
    """
    #!/usr/bin/env bash
    set -Eeuo pipefail
    source ${projectDir}/lib/local_postgres.sh
    use_database "${postgres_data}"
    python3 ${dataload_home}/07_run_queries/plan_queries.py \
        --templates ${query_yamls_path} --subgraphs ${subgraphs} \
        --out ${out_dir} --neo-stores \$(readlink -f ${neo_stores}) --neo-archives ${neo_archives} \
        ${only ? "--only ${only}" : ""} ${stack_queries ? "--stack-queries ${stack_queries}" : ""} -o queries_plan.json
    """
}

// The Neo4j store of the build the database is of, unpacked and kept: the
// queries of every later update run on it. The store that is there is used
// when it is of that build; otherwise the build's archive is unpacked in its
// place, so one store is kept for each graph of an environment. The plan has
// already said which of the two it will be, and refused archives that say
// they are of another build.
process unpack_neo {
    cache false
    memory "4 GB"
    time "48h"
    cpus "16"

    input:
    tuple val(subgraph), val(build), val(archive)
    path(neo_stores)

    output:
    tuple val(subgraph), env(STORE)

    script:
    """
    #!/usr/bin/env bash
    set -Eeuo pipefail
    STORES=\$(readlink -f ${neo_stores})
    STORE="\$STORES/${subgraph}_neo4j"
    # the id of the build a store's BUILD file says, or of this graph in the BUILD file of a release
    build_of() { python3 -c 'import json,sys; b=json.load(open(sys.argv[1])); print((b.get("graphs", {}).get(sys.argv[2], {}) if "graphs" in b else b).get("id", ""))' "\$1" ${subgraph} 2>/dev/null || true; }

    if [ -f "\$STORE/BUILD" ] && [ "\$(build_of "\$STORE/BUILD")" = "${build}" ]; then
        echo "Using the store kept for ${subgraph}: \$STORE"
    else
        if [ ! -f "${archive}" ]; then
            echo "ERROR: no Neo4j store of build ${build} is kept at \$STORE, and there is no archive ${archive} to unpack one from" >&2
            exit 1
        fi
        ARCHIVES_BUILD="\$(dirname "${archive}")/BUILD"
        if [ -f "\$ARCHIVES_BUILD" ] && [ "\$(build_of "\$ARCHIVES_BUILD")" != "${build}" ]; then
            echo "ERROR: ${archive} is of build '\$(build_of "\$ARCHIVES_BUILD")', the database is of build ${build}; the store kept at \$STORE is left as it is" >&2
            exit 1
        fi
        echo "Unpacking ${archive} to \$STORES (in the place of any store of another build)"
        # Unpacked beside its place and moved there when it is whole: a
        # directory with a BUILD file is taken for a store, and an unpacking
        # that was killed must not leave one.
        UNPACKING="\$STORES/.unpacking_${subgraph}"
        rm -rf "\$STORE" "\$UNPACKING"
        mkdir -p "\$UNPACKING"
        # -S: recreate the holes of the sparse archive (see package_neo.nf)
        tar --use-compress-program="xz -d -T${task.cpus}" -Sxf "${archive}" -C "\$UNPACKING"
        if [ "\$(build_of "\$UNPACKING/${subgraph}_neo4j/BUILD")" != "${build}" ]; then
            echo "ERROR: ${archive} is of build '\$(build_of "\$UNPACKING/${subgraph}_neo4j/BUILD")', the database is of build ${build}" >&2
            rm -rf "\$UNPACKING"
            exit 1
        fi
        mv "\$UNPACKING/${subgraph}_neo4j" "\$STORE"
        rmdir "\$UNPACKING"
    fi
    """
}

// The new and changed tables into the database, each swapped into place, and
// the tables of removed queries dropped (load_postgres.py queries).
process load_queries {
    cache false
    memory "32 GB"
    time "48h"
    cpus "8"

    input:
    path(query_table_files)
    path(plan)
    val(postgres_data)

    output:
    path("queries_loaded.txt")

    script:
    """
    #!/usr/bin/env bash
    set -Eeuo pipefail
    source ${projectDir}/lib/local_postgres.sh
    use_database "${postgres_data}"
    REMOVE=\$(python3 -c 'import json,sys; p=json.load(open(sys.argv[1])); print(" ".join("--remove %s:%s" % (g, q) for g, qs in p["to_remove"].items() for q in qs))' ${plan})
    python3 ${projectDir}/processes/08_create_postgres/load_postgres.py queries --wait-for-lock \$REMOVE \
        --parallel-workers ${params.pg_parallel_workers} ${params.external_pg_maintenance_work_mem ? '--maintenance-work-mem ' + params.external_pg_maintenance_work_mem : ''} \
        | tee queries_loaded.txt
    """
}

// queries.tar.xz again: the tables this update made, with the tables it did
// not change, which the build keeps in out/query_tables; and the table files
// of removed queries taken out of out/, so that what is published is what is
// loaded. When the archive already holds just these tables and templates
// (nothing was run or removed and no template edited) it is left as it is:
// packing every table again costs far more than a small update does. It reads
// and changes out/, which is no input, so it is never served from cache.
process package_updated_queries {
    cache false
    memory "4 GB"
    time "24h"
    cpus "16"

    input:
    path(query_table_files)
    path(plan)
    path(query_templates)
    path(out)

    publishDir "${params.out}", overwrite: true, pattern: "queries{.tar.xz,_contents.json}"

    output:
    path("queries.tar.xz"), optional: true
    path("queries_contents.json"), optional: true

    script:
    """
    #!/usr/bin/env bash
    set -Eeuo pipefail
    OUT=\$(readlink -f ${out})
    mkdir -p release/queries/tables
    cp -rL ${query_templates} release/queries/query_templates

    # the tables this update made
    for f in matq_*; do
        [ -e "\$f" ] || continue
        ln -s "\$(readlink -f "\$f")" release/queries/tables/
    done

    # the tables it did not change, of those out/query_tables holds, are added; what
    # it removed leaves out/ (07_run_queries/assemble_queries.py)
    python3 ${projectDir}/../07_run_queries/assemble_queries.py --out "\$OUT" --plan ${plan} --tables release/queries/tables

    # what the archive would hold (07_run_queries/queries_contents.py)
    python3 ${projectDir}/../07_run_queries/queries_contents.py release/queries > queries_contents.json
    if [ -f "\$OUT/queries.tar.xz" ] && [ -f "\$OUT/queries_contents.json" ] \
            && [ "\$(cat queries_contents.json)" = "\$(cat "\$OUT/queries_contents.json")" ]; then
        echo "queries.tar.xz already holds these tables and templates: left as it is"
        rm queries_contents.json
        exit 0
    fi

    set +e
    tar --warning=no-file-changed -chf - release | xz -T${task.cpus} -6 > queries.tar.xz
    rc=("\${PIPESTATUS[@]}")
    set -e
    if [ "\${rc[0]}" -gt 1 ] || [ "\${rc[1]}" -ne 0 ]; then
        echo "packaging the queries failed (tar exit \${rc[0]}, xz exit \${rc[1]})" >&2
        exit 1
    fi
    """
}

// The templates to where the API reads them from, once their tables are
// loaded: it rescans the directory and serves them without a restart.
process update_templates {
    cache false
    memory "1 GB"
    time "1h"

    input:
    path(query_templates)
    val(templates_dest)
    // ordering only: the tables are loaded before their templates are served
    val(loaded)

    output:
    val(true)

    script:
    """
    #!/usr/bin/env bash
    set -Eeuo pipefail
    if [ -n "${templates_dest}" ]; then
        mkdir -p "${templates_dest}"
        # -L: the templates are staged as a link; --delete: a removed template goes
        rsync -rtL --delete ${query_templates}/ "${templates_dest}/"
        echo "Templates copied to ${templates_dest}"
    else
        echo "No templates_dest given: the templates the API serves from are left as they are"
    fi
    """
}

// Each loaded table has its rows, and each example of its template returns
// rows through the API when one is given (07_run_queries/check_queries.py).
process check_queries {
    cache false
    memory "4 GB"
    time "2h"

    input:
    path(plan)
    path(query_templates)
    val(postgres_data)
    val(api_url)
    val(dataload_home)
    // ordering only
    val(templates_updated)

    publishDir "${params.out}", overwrite: true

    output:
    path("queries_check.txt")

    script:
    """
    #!/usr/bin/env bash
    set -Eeuo pipefail
    source ${projectDir}/lib/local_postgres.sh
    use_database "${postgres_data}"
    python3 ${dataload_home}/07_run_queries/check_queries.py --plan ${plan} --templates ${query_templates} \
        ${api_url ? "--api-url ${api_url}" : ""} | tee queries_check.txt
    """
}
