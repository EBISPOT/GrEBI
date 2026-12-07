#!/bin/bash
#
# Run the full E2E test for a given test subgraph.
#
# Runs the Nextflow pipeline with --export_snapshots true, which causes the
# integration test process to also export DB/API snapshots and compare them
# against expected output in tests/expected_output/<subgraph>/.
#
# Usage:
#   ./tests/run_e2e.sh <subgraph_name>
#
# Example:
#   ./tests/run_e2e.sh test_clique_merge
#
# The build of test_ai_anno is then also the subject of the tests of updating
# queries without a dataload (tests/run_queries_e2e.sh): its templates are
# edited, and the update run on the build this script has just made.
#
set -Eeuo pipefail

SUBGRAPH="${1:?Usage: $0 <subgraph_name>}"

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
GREBI_HOME="$(dirname "$SCRIPT_DIR")"

echo "=============================================="
echo "GrEBI E2E Test: ${SUBGRAPH}"
echo "=============================================="
echo "GREBI_HOME: ${GREBI_HOME}"
echo ""

export GREBI_SUBGRAPHS="${SUBGRAPH}"
export GREBI_NF_CONFIG="${GREBI_NF_CONFIG:-dataload/nextflow/local_4g_nextflow.config}"
export GREBI_NF_DOWNLOAD_CONFIG="${GREBI_NF_DOWNLOAD_CONFIG:-dataload/nextflow/download_local.config}"
export GREBI_NF_EXTRA_ARGS="${GREBI_NF_EXTRA_ARGS:---export_snapshots true}"

cd "${GREBI_HOME}"
bash dataload/scripts/download_local.sh
bash dataload/scripts/dataload_local.sh

if [ "${SUBGRAPH}" = "test_ai_anno" ]; then
    bash tests/run_queries_e2e.sh
fi
