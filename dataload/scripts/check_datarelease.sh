#!/bin/bash

if [ "$#" -ne 1 ]; then
  echo "Usage: $0 <datarelease_path>"
  exit 1
fi

DATARELEASE_PATH=$1

if [ ! -d "$DATARELEASE_PATH" ]; then
  echo "Data release path $DATARELEASE_PATH does not exist"
  exit 1
fi

# Discover subgraphs from neo4j archives
SUBGRAPHS=($(ls "$DATARELEASE_PATH"/*_neo4j.tar.xz 2>/dev/null | sed 's|.*/||; s|_neo4j.tar.xz||'))
if [ ${#SUBGRAPHS[@]} -eq 0 ]; then
  echo "No neo4j archives (*_neo4j.tar.xz) found in $DATARELEASE_PATH"
  exit 1
fi

echo "Checking data release at $DATARELEASE_PATH (subgraphs: ${SUBGRAPHS[*]})"

for SUBGRAPH in "${SUBGRAPHS[@]}"; do
  for f in "${SUBGRAPH}_neo4j.tar.xz" "${SUBGRAPH}_metadata.json"; do
    if [ ! -f "$DATARELEASE_PATH/$f" ]; then
      echo "$f not found in $DATARELEASE_PATH"
      exit 1
    fi
  done
done
# postgres.tar.xz is optional: the Postgres data ships inside release.tar.xz,
# and the standalone archive is only produced when params.package_postgres is
# on (off on codon, where it overflowed the scratch quota).
if [ ! -f "$DATARELEASE_PATH/release.tar.xz" ]; then
  echo "release.tar.xz not found in $DATARELEASE_PATH"
  exit 1
fi
# The release is two files: release.tar.xz is the base of the build, which
# changes only with a dataload, and queries.tar.xz the query templates and
# tables, which an update of the queries replaces.
if [ ! -f "$DATARELEASE_PATH/queries.tar.xz" ]; then
  echo "queries.tar.xz not found in $DATARELEASE_PATH"
  exit 1
fi
# Which build this is; the query tables are of it and go into no other.
if [ ! -f "$DATARELEASE_PATH/BUILD" ]; then
  echo "BUILD not found in $DATARELEASE_PATH"
  exit 1
fi
# What linking a query's results needs, published so that the queries of the
# release can be updated without a dataload.
for SUBGRAPH in "${SUBGRAPHS[@]}"; do
  for f in entity_metadata.jsonl groups.txt; do
    if [ ! -f "$DATARELEASE_PATH/linking/$SUBGRAPH/$f" ]; then
      echo "linking/$SUBGRAPH/$f not found in $DATARELEASE_PATH"
      exit 1
    fi
  done
done
if [ ! -f "$DATARELEASE_PATH/postgres.tar.xz" ]; then
  echo "note: no standalone postgres.tar.xz in $DATARELEASE_PATH (postgres data is inside release.tar.xz)"
fi
if [ ! -d "$DATARELEASE_PATH/query_results" ]; then
  echo "query_results/ not found in $DATARELEASE_PATH"
  exit 1
fi
# The tables are published per graph, each as CSV and as Parquet
for SUBGRAPH in "${SUBGRAPHS[@]}"; do
  if [ ! -f "$DATARELEASE_PATH/query_results/$SUBGRAPH/queries.json" ]; then
    echo "query_results/$SUBGRAPH/queries.json not found in $DATARELEASE_PATH"
    exit 1
  fi
  for CSV in "$DATARELEASE_PATH"/query_results/$SUBGRAPH/*.csv.gz; do
    if [ ! -f "${CSV%.csv.gz}.parquet" ]; then
      echo "${CSV%.csv.gz}.parquet not found: every table is published as CSV and as Parquet"
      exit 1
    fi
  done
done
