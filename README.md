# Reusability of public omics data

Researchers deposit sequencing and gene-expression data in public repositories (GEO, SRA) so that others can use it again. But how often does that actually happen?

This project measures it. It follows datasets from the moment they are deposited to the moment they appear in later scientific papers, and asks:

- How much public data is reused by someone other than its creators?
- How quickly does the first reuse happen, and how does reuse change over time?
- Which repositories, data types, species and journals are reused most?
- What makes a dataset more likely to be reused?

## How it works

1. **Collect** — gather the full text of open-access biomedical articles.
2. **Link** — find which public datasets each article mentions.
3. **Enrich** — attach repository records to each dataset (type, species, release date, and so on).
4. **Analyse** — compute reuse patterns and produce the figures.

The analysis lives in the notebooks (`create` → `analyze` → `visualize`), and the resulting plots are in `figures/`.

## Running

Everything runs through [Nextflow](https://www.nextflow.io/) (`main.nf`, settings in `nextflow.config`):

```bash
nextflow run main.nf --limit 1             # quick test on a single archive
nextflow run main.nf -resume               # full run: collection, then notebooks and RUN_REPORT.md
nextflow run main.nf --mode analyze        # only notebooks (create -> analyze -> visualize) + RUN_REPORT.md
nextflow run main.nf --mode reuse_check    # check generator/reuser roles (see below)
```

Collection steps that query NCBI run one after another (GEO -> SRA -> SRA re-check -> gold standard), and
every step is retried by Nextflow; `-resume` continues after an interruption. Results are written to
`data/`, executed notebooks to `data/executed/`, figures to `figures/`.

Setup on a new machine:

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python -m ipykernel install --user --name reusability-venv   # kernel used by the notebooks
```

The SRA steps also need NCBI EDirect (`esearch`, `efetch`) in `PATH`; `NCBI_API_KEY` in the environment
raises the NCBI rate limit from 3 to 10 requests per second.

## Checking generator/reuser roles

`--mode reuse_lca` (after `--mode reuse_check --text_check_scope all` has written `pairs.csv`) checks the
roles without manual labels: for every pair it collects independent signals — the date heuristic, the
repository's own paper link (GEO series PubMed IDs; SRA `Study_Pubmed_id` and BioProject → PubMed),
whether someone named in the GEO series is an author of the paper, and the model labels that exist so
far — and fits a latent class model (Dawid–Skene / Hui–Walter). It reports how often each signal is
right, with bootstrap intervals, a probability per pair, and a check of the independence assumption
(`data/reuse_check/lca/lca_summary.md`). Rerun it as the text check finishes more chunks.


`--mode reuse_check` (after a full run):

1. compares the date-based roles with the paper that GEO itself lists for each series
   (`data/reuse_check/geo_link_summary.md`);
2. reads the article text (Methods, Data availability, paragraphs with the accession) with a local LLM
   (`llm_model` in `nextflow.config`, vLLM image, one GPU) and writes `labels_all.csv.gz`,
   `review_summary.md` and `review_todo.csv` (only the pairs a person needs to look at) to
   `data/reuse_check/<scope>/`. `--text_check_scope sample` (default) takes 40 pairs per stratum;
   `--text_check_scope all` takes every pair, most informative first, in chunks of 20,000 pairs
   (one task each, so `-resume` continues after an interruption). Whether the cited GEO/SRA accession
   matches where the data were taken from (raw reads vs processed GEO tables) is decided by rules on
   the paragraphs that mention the accession, not by the model.

## Numbers for the manuscript, roles v2 and sanity checks

Run from the repository root after `--mode reuse_check` and the latent class check; nothing in
`data/` or `figures/` is overwritten, new outputs go to `data/roles_v2/` and `data/manuscript_numbers/`.

```bash
# latent class model with all model labels (writes to a new folder)
mkdir -p data/reuse_check/lca_full && (cd data/reuse_check/lca_full && \
  ../../../.venv/bin/python ../../../scripts/reuse_check/lca.py --signals ../lca/pair_signals.csv.gz --labels-dir ../all/labels)
.venv/bin/python scripts/roles_v2.py               # role variants: heuristic, lca (main), model, lca_no_mentioned
.venv/bin/python scripts/manuscript_numbers.py --variant heuristic=data --variant lca=data/roles_v2/lca \
    --variant model=data/roles_v2/model --variant lca_no_mentioned=data/roles_v2/lca_no_mentioned
.venv/bin/python scripts/sanity_checks.py          # years, shares, consistency, NRI normalisation
.venv/bin/python scripts/europepmc_spotcheck.py    # accession -> article counts vs Europe PMC search
scripts/render_figures.sh lca heuristic            # figures per variant in data/roles_v2/figures_<variant>/
.venv/bin/python scripts/annotation_sample.py      # 300 pairs for manual annotation (blind file + key)
```

`data/manuscript_numbers/manuscript_numbers.md` is the single table of every number the manuscript
uses, one column per role variant; edit the script, not the table.
