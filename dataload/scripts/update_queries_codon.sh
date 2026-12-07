#!/bin/bash
#
# Update the materialised queries of an environment (dev or prod) on codon
# without a dataload: plan which query templates are new, changed or removed,
# run the new and changed ones on the Neo4j store of the build the database is
# of, and load their tables (dataload/nextflow/queries.nf). The node, edge and
# blob tables are not touched.
#
#   update_queries_codon.sh --dry_run true        what would be done
#   update_queries_codon.sh                       do it
#   update_queries_codon.sh --only_queries a,b    only these queries
#
# The external PostgreSQL is given as for dataload_codon_external_pg.sh. Per
# environment, also set:
#   GREBI_NEO_STORES      where the environment's unpacked Neo4j stores are kept
#                         (one per graph; unpacked from the build's archives in
#                         out/ the first time, and reused from then on)
#   GREBI_TEMPLATES_DEST  the directory that API reads its query templates from,
#                         if it can be written from here (optional: without it
#                         the templates there are left, and must reach the API
#                         by another route)
#   GREBI_API_URL         the environment's API, to check that it serves what
#                         was loaded (optional: without it only the rows are
#                         checked). The examples of a new template can only be
#                         asked of an API that has the template, so give this
#                         when the templates are there by the time of the check.

if [ -z "$GREBI_SUBGRAPHS" ]; then
  echo "Set GREBI_SUBGRAPHS (comma-separated) to run this script"
  exit 1
fi

if [ -z "$PGPASSWORD" ]; then
  echo "Set PGPASSWORD before running this script"
  exit 1
fi

export GREBI_HOME=${GREBI_HOME:-/nfs/production/parkinso/spot/grebi}
export GREBI_DATALOAD_HOME=$GREBI_HOME/dataload
export GREBI_QUERY_YAMLS_PATH=${GREBI_QUERY_YAMLS_PATH:-$GREBI_HOME/query_templates}
export GREBI_NOBACKUP=${GREBI_NOBACKUP:-/hps/nobackup/parkinso/spot/grebi}
export GREBI_OUT_DIR=$GREBI_NOBACKUP/out
export GREBI_IS_EBI=true
export GREBI_NEXTFLOW_CONFIG=$GREBI_DATALOAD_HOME/nextflow/codon_nextflow.config
export NXF_WORK=$GREBI_NOBACKUP/NXF_WORK
export NXF_HOME=$GREBI_NOBACKUP/NXF_HOME
export NXF_TEMP=$GREBI_NOBACKUP/NXF_TEMP
export NXF_SINGULARITY_CACHEDIR=$GREBI_NOBACKUP/NXF_SINGULARITY_CACHEDIR
module load nextflow/24.10.3

# External PostgreSQL connection. The host, database and password come from
# the caller (the deployment's CI), not from this repository.
export PGHOST=${PGHOST:?PGHOST must be set to the external PostgreSQL host}
export PGPORT=${PGPORT:-5432}
export PGDATABASE=${PGDATABASE:?PGDATABASE must be set to the external PostgreSQL database}
export PGUSER=${PGUSER:-spot}
# PGPASSWORD is set by the caller

GREBI_NEO_STORES=${GREBI_NEO_STORES:-$GREBI_NOBACKUP/neo_stores}

# Its own launch directory and its own Nextflow history (NXF_CACHE_DIR holds
# it): -resume takes up the last session of the history, and with one history
# that would be the dataload's, which the update has no business in and which
# one run holds at a time. The work directory is shared.
LAUNCH_DIR=$GREBI_NOBACKUP/update_queries
export NXF_CACHE_DIR=$LAUNCH_DIR/NXF_CACHE_DIR
export REPORTS_DIR=$GREBI_OUT_DIR/reports/update_queries

srun --time 1:0:0 --mem 4g mkdir -p $NXF_CACHE_DIR $GREBI_NEO_STORES $REPORTS_DIR

cd $LAUNCH_DIR
srun --time 6-0:0:0 --mem 32g nextflow $GREBI_DATALOAD_HOME/nextflow/queries.nf -c $GREBI_NEXTFLOW_CONFIG -resume \
  --neo_stores $GREBI_NEO_STORES \
  ${GREBI_API_URL:+--api_url $GREBI_API_URL} \
  ${GREBI_TEMPLATES_DEST:+--templates_dest $GREBI_TEMPLATES_DEST} \
  -with-report $REPORTS_DIR/report.html \
  -with-trace $REPORTS_DIR/trace.txt \
  -with-timeline $REPORTS_DIR/timeline.html \
  "$@"
