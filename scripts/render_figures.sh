#!/usr/bin/env bash
# Render visualize.ipynb on a role variant from scripts/roles_v2.py without touching data/ or figures/.
# Usage: scripts/render_figures.sh <variant> [<variant> ...]   (run from the repository root)
set -euo pipefail
root=$(pwd)
for v in "$@"; do
  sb="$root/data/roles_v2/figures_$v"
  mkdir -p "$sb/figures" "$sb/notebooks"
  ln -sfn "$root/data/roles_v2/$v" "$sb/data"
  cp "$root/notebooks/visualize.ipynb" "$sb/notebooks/visualize.ipynb"
  (cd "$sb/notebooks" && "$root/.venv/bin/python" -m jupyter nbconvert --to notebook --execute \
      --ExecutePreprocessor.kernel_name=reusability-venv --ExecutePreprocessor.timeout=-1 \
      visualize.ipynb --output visualize.executed.ipynb)
  echo "$v: $(ls "$sb/figures" | wc -l) figures in $sb/figures"
done
