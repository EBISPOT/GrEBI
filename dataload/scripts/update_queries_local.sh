#!/bin/bash
#
# Update the materialised queries of a local build without a dataload: run the
# new and changed query templates on the build's Neo4j store and load their
# tables (dataload/nextflow/queries.nf). The build is the one in ./out, as
# dataload_local.sh left it.
#
# The database is one of:
#   GREBI_STACK=<dir>          a stack, the directory a release.tar.xz and its
#                              queries.tar.xz were unpacked in. Stop the stack
#                              first (it must have been started once, to
#                              have loaded its queries): the update starts
#                              its PostgreSQL itself, runs Neo4j on its store
#                              and puts the templates where its API reads
#                              them. The stack then starts with the updated
#                              queries.
#   GREBI_POSTGRES_DATA=<dir>  a PostgreSQL data directory alone
#   PGHOST, PGPORT, ...        a running server
#
# Usage:
#   GREBI_SUBGRAPHS=<names> GREBI_STACK=<dir> \
#       dataload/scripts/update_queries_local.sh [--dry_run true] [--only_queries a,b] ...
#
# GREBI_QUERY_YAMLS_PATH gives other templates than ./query_templates. Further
# arguments go to nextflow (see the parameters at the top of queries.nf).

if [ -z "$GREBI_SUBGRAPHS" ]; then
  echo "Set GREBI_SUBGRAPHS (comma-separated) to run this script"
  exit 1
fi

if [ -z "$GREBI_NF_CONFIG" ]; then
  echo "GREBI_NF_CONFIG not set, using default local 4 GB RAM config"
  GREBI_NF_CONFIG="dataload/nextflow/local_4g_nextflow.config"
fi

SCRIPT_PATH=$(dirname "$(readlink -f "$0")")
GREBI_HOME=$(dirname $(dirname $SCRIPT_PATH))

TMP_DIR=$(readlink -f $GREBI_HOME/tmp 2>/dev/null || echo $GREBI_HOME/tmp)
OUT_DIR=$(readlink -f $GREBI_HOME/out 2>/dev/null || echo $GREBI_HOME/out)
GREBI_DOWNLOADS_PATH=${GREBI_DOWNLOADS_PATH:-$GREBI_HOME/downloads}
GREBI_DOWNLOADS_PATH=$(readlink -f $GREBI_DOWNLOADS_PATH 2>/dev/null || echo $GREBI_DOWNLOADS_PATH)
GREBI_QUERY_YAMLS_PATH=${GREBI_QUERY_YAMLS_PATH:-$GREBI_HOME/query_templates}

# Its own launch directory and its own Nextflow history (NXF_CACHE_DIR holds
# it): -resume takes up the last session of the history, and with one history
# that would be the dataload's, which the update has no business in and which
# one run holds at a time. The work directory is shared.
LAUNCH_DIR=$TMP_DIR/update_queries
mkdir -p $TMP_DIR/NXF_WORK $TMP_DIR/NXF_HOME $TMP_DIR/NXF_TEMP $LAUNCH_DIR/NXF_CACHE_DIR $GREBI_DOWNLOADS_PATH

HOST_UID=$(id -u)
HOST_GID=$(id -g)
if [ "$(uname)" = "Darwin" ]; then
  USER_OPT="--user 0:0"
else
  USER_OPT="--user $HOST_UID:$HOST_GID --group-add $(stat -c %g /var/run/docker.sock)"
fi

# What lies outside GREBI_HOME is mounted too: into this container, and, for
# what the tasks reach by path, into theirs (GREBI_EXTRA_MOUNTS, read by the
# local nextflow configs; the work directory they mount themselves).
EXTRA_VOLS=""
EXTRA_MOUNTS=""
case "$TMP_DIR" in "$GREBI_HOME"*) ;; *) EXTRA_VOLS="$EXTRA_VOLS -v $TMP_DIR:$TMP_DIR" ;; esac
case "$GREBI_QUERY_YAMLS_PATH" in "$GREBI_HOME"*) ;; *) EXTRA_VOLS="$EXTRA_VOLS -v $GREBI_QUERY_YAMLS_PATH:$GREBI_QUERY_YAMLS_PATH" ;; esac
outside() {
  case "$1" in "$GREBI_HOME"*) ;; *) EXTRA_VOLS="$EXTRA_VOLS -v $1:$1"; EXTRA_MOUNTS="$EXTRA_MOUNTS,$1" ;; esac
}
outside "$OUT_DIR"

DATABASE_ARGS=""
if [ -n "$GREBI_STACK" ]; then
  GREBI_STACK=$(readlink -f "$GREBI_STACK")
  if [ ! -d "$GREBI_STACK/postgres_data" ]; then
    echo "$GREBI_STACK has no postgres_data: it is not an unpacked release"
    exit 1
  fi
  DATABASE_ARGS="--postgres_data $GREBI_STACK/postgres_data --stack_queries $GREBI_STACK/queries/tables --neo_stores $GREBI_STACK --templates_dest $GREBI_STACK/queries/query_templates"
  outside "$GREBI_STACK"
elif [ -n "$GREBI_POSTGRES_DATA" ]; then
  GREBI_POSTGRES_DATA=$(readlink -f "$GREBI_POSTGRES_DATA")
  DATABASE_ARGS="--postgres_data $GREBI_POSTGRES_DATA"
  # its parent: the lock that keeps two servers off the directory is beside it
  outside "$(dirname "$GREBI_POSTGRES_DATA")"
fi

docker run \
  $USER_OPT \
  -v /var/run/docker.sock:/var/run/docker.sock \
  -v $GREBI_HOME:$GREBI_HOME \
  -v $GREBI_DOWNLOADS_PATH:$GREBI_DOWNLOADS_PATH \
  $EXTRA_VOLS \
  -e GREBI_HOME=$GREBI_HOME \
  -e GREBI_OUT_DIR=$OUT_DIR \
  -e GREBI_QUERY_YAMLS_PATH=$GREBI_QUERY_YAMLS_PATH \
  -e GREBI_DATALOAD_HOME=$GREBI_HOME/dataload \
  -e GREBI_SUBGRAPHS=$GREBI_SUBGRAPHS \
  -e GREBI_DOWNLOADS_PATH=$GREBI_DOWNLOADS_PATH \
  -e GREBI_EXTRA_MOUNTS=$EXTRA_MOUNTS \
  -e PGHOST -e PGPORT -e PGDATABASE -e PGUSER -e PGPASSWORD -e PGSSLMODE \
  -e NXF_USRMAP=${HOST_UID} \
  -e HOST_UID=${HOST_UID} \
  -e HOST_GID=${HOST_GID} \
  -e NXF_WORK=$TMP_DIR/NXF_WORK \
  -e NXF_HOME=$TMP_DIR/NXF_HOME\
  -e NXF_TEMP=$TMP_DIR/NXF_TEMP \
  -e NXF_CACHE_DIR=$LAUNCH_DIR/NXF_CACHE_DIR \
  ghcr.io/ebispot/grebi_combined:dev \
  bash -c "cd $LAUNCH_DIR && nextflow $GREBI_HOME/dataload/nextflow/queries.nf \
    -c $GREBI_HOME/$GREBI_NF_CONFIG -resume $DATABASE_ARGS $*"
