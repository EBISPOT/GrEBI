process construct_release {
    cache "lenient"
    memory "4 GB"
    time "8h"
    cpus "4"

    // The base of a build: what changes only with a dataload. The query
    // templates and tables are queries.tar.xz (package_queries), which unpacks
    // beside these, so a changed query does not repack the stores.
    input:
    path(neo_dbs)
    path(postgres_db)
    path(metadata_jsons)
    // the build of each graph: <graph>_build.json
    path(build_jsons)
    val(subgraphs)
    val(out_dir)
    val(docker_image)
    val(dataload_home)

    // Symlinks, not a copy: nothing downstream reads out/release (staging and
    // the FTP push both consume the tarballs), and a copy dereferences the
    // store symlinks below into ~4 TB of duplicate data per run.
    publishDir "${out_dir}", overwrite: true, mode: 'symlink', pattern: "release"

    output:
    path("release"), emit: release
    path("BUILD"), emit: build

    script:
    """
    #!/usr/bin/env bash
    set -Eeuo pipefail

    RELEASE_DIR="release"
    mkdir -p "\$RELEASE_DIR"

    # Symlink all database artefacts into the release directory
    for neo in ${neo_dbs}; do
        ln -s \$(readlink -f "\$neo") "\$RELEASE_DIR/"
    done
    ln -s \$(readlink -f ${postgres_db}) "\$RELEASE_DIR/"
    for meta in ${metadata_jsons}; do
        cp "\$meta" "\$RELEASE_DIR/"
    done
    python3 ${dataload_home}/scripts/build_id.py release -o BUILD ${build_jsons}
    cp BUILD "\$RELEASE_DIR/BUILD"

    # Generate the run script
    python3 ${dataload_home}/scripts/generate_run_script.py \
        --subgraphs ${subgraphs} \
        --image ${docker_image} \
        -o "\$RELEASE_DIR/grebi_dev.sh"
    """
}

// out/BUILD: which build each graph in out/ is of. It is the last thing a
// dataload publishes, after its archives are packed, its queries loaded and
// its tests passed, and the workflow takes it away when it starts: an update
// of the queries (queries.nf) reads it to know that out/ is whole and of the
// database's build.
process publish_build {
    cache "lenient"
    memory "1 GB"
    time "10m"

    input:
    path(release_build, stageAs: "release/BUILD")
    // ordering only: the steps that finish a dataload
    val(finished)
    val(out_dir)

    publishDir "${out_dir}", overwrite: true, mode: 'copy'

    output:
    path("BUILD")

    script:
    """
    cp release/BUILD BUILD
    """
}
