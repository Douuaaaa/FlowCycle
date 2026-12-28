#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
DS="${1:-demo}"
python -m flowcycle.pipeline --dataset "$DS"
python -m flowcycle.ml --dataset "$DS"
echo "Traitements terminés. Lancer : streamlit run app.py"
