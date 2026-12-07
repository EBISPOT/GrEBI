// queries.tar.xz: the query templates and the query tables of every graph,
// the part of a release that changes between dataloads. It unpacks into the
// release directory (release/queries/), and the stack loads the tables into
// its database when it first starts (load_postgres.py queries).
process package_queries {
    cache "lenient"
    memory "4 GB"
    time "24h"
    cpus "16"

    input:
    path(query_table_files)
    path(query_templates)
    // content hash of query_templates (a directory input is hashed by path
    // only), so an added or edited template re-packs on resume
    val(query_templates_fingerprint)
    val(out_dir)

    publishDir "${out_dir}", overwrite: true

    output:
    path("queries.tar.xz"), emit: archive
    // what the archive holds, for an update of the queries to tell whether it
    // would pack the same again (07_run_queries/queries_contents.py)
    path("queries_contents.json"), emit: contents

    script:
    """
    #!/usr/bin/env bash
    set -Eeuo pipefail
    mkdir -p release/queries/tables
    cp -rL ${query_templates} release/queries/query_templates
    # the four files of each table (a graph without queries has none)
    for f in matq_*; do
        [ -e "\$f" ] || continue
        ln -s "\$(readlink -f "\$f")" release/queries/tables/
    done
    python3 ${projectDir}/../07_run_queries/queries_contents.py release/queries > queries_contents.json
    set +e
    # xz threads = allocated cpus, not -T0: see package_postgres.nf
    tar --warning=no-file-changed -chf - release | xz -T${task.cpus} -6 > queries.tar.xz
    rc=("\${PIPESTATUS[@]}")
    set -e
    if [ "\${rc[0]}" -gt 1 ] || [ "\${rc[1]}" -ne 0 ]; then
        echo "packaging the queries failed (tar exit \${rc[0]}, xz exit \${rc[1]})" >&2
        exit 1
    fi
    """
}
