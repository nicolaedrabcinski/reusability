#!/usr/bin/env bash
# 09.12: Europe PMC dates for undated papers -> analyze -> heuristic roles -> pair signals -> LCA
# -> roles_v2 -> manuscript numbers -> figures (LCA main, heuristic side). Log: run.log next to this file.
set -euo pipefail
R=~/reusability; PY=$R/.venv/bin/python; RD=$R/data/reuse_check
cd $R
step() { echo "== $(date -Is) $*"; }
step "wait for epmc_dates"
while [ ! -s data/epmc_dates_filled.csv ] || ps -eo args | grep -q "^$PY scripts/epmc_dates.py"; do sleep 20; done
tail -n 1 logs/epmc_dates.log
step "analyze (create, analyze, visualize, report)"
PATH=$HOME/.local/bin:$PATH nextflow run main.nf --mode analyze > logs/analyze_20261209.log 2>&1
tail -n 5 logs/analyze_20261209.log
step "pair signals with the new heuristic roles"
mkdir -p $RD/lca_dates && cd $RD/lca_dates
$PY $R/scripts/reuse_check/pair_signals.py --pairs $RD/all/pairs.csv --geo-pairs $RD/geo_link_pairs.csv.gz \
    --pmc-pmid $RD/pmc_pmid.csv $RD/pmc_pmid_sra.csv --authors $RD/pubmed_authors.csv.gz \
    --geo-names $RD/geo_contributors.csv.gz --sra-links $RD/sra_study_pubmed.csv --refine $R/data/pubmed_mappings.tsv \
    --matrix $R/data/metadata_matrix_filtered.csv
step "latent class model"
$PY $R/scripts/reuse_check/lca.py --signals pair_signals.csv.gz --labels-dir $RD/all/labels --boot 200 --seed 20261122 > lca.log 2>&1
head -n 4 lca_summary.md
cd $R
step "roles_v2"
$PY scripts/roles_v2.py --lca $RD/lca_dates/lca_pairs.csv.gz
step "manuscript numbers"
$PY scripts/manuscript_numbers.py --variant frozen=data --variant heuristic=data/roles_v2/heuristic \
    --variant lca=data/roles_v2/lca --variant model=data/roles_v2/model \
    --variant lca_no_mentioned=data/roles_v2/lca_no_mentioned --out data/manuscript_numbers
step "figures"
scripts/render_figures.sh lca heuristic > data/roles_v2/render.log 2>&1
tail -n 2 data/roles_v2/render.log
mkdir -p figures_heuristic
cp data/roles_v2/figures_lca/figures/* figures/
cp data/roles_v2/figures_heuristic/figures/* figures_heuristic/
step "done: $(ls figures | wc -l) figures in figures/, $(ls figures_heuristic | wc -l) in figures_heuristic/"
