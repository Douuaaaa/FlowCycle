#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
export FLOWCYCLE_ROOT="$PWD"
export FLOWCYCLE_DATASET="${1:-demo}"
printf ':quit\n' | spark-shell --master local[2] -i graphx/stations.scala | tee /tmp/flowcycle_graph.log
grep -q '^FLOWCYCLE_GRAPH_OK' /tmp/flowcycle_graph.log
