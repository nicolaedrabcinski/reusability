"""Sanity checks of the numbers and figures of the frozen run (writes a Markdown report).

  1. Which publication years each figure series contains, and why Fig. 3/4 lack 2025 and show 2026.
  2. Whether shares that should add to 100% do, and what the denominators are.
  3. Consistency between the tables (papers.csv vs matrix, datasets without class, funnel).
  4. Time normalisation of NRI (reference date and clipping).
Usage: .venv/bin/python scripts/sanity_checks.py --data data --out data/manuscript_numbers/sanity_checks.md
"""
import argparse
import json
import re

import numpy as np
import pandas as pd

ap = argparse.ArgumentParser()
ap.add_argument('--data', default='data')
ap.add_argument('--notebook', default='notebooks/visualize.ipynb')
ap.add_argument('--out', default='data/manuscript_numbers/sanity_checks.md')
args = ap.parse_args()

m = pd.read_csv(f'{args.data}/metadata_matrix_filtered.csv', low_memory=False)
p = pd.read_csv(f'{args.data}/papers.csv')
m['pmc_dt'] = pd.to_datetime(m.pmc_date, errors='coerce')
L = ['# Sanity checks of the frozen run', '', f'Data: `{args.data}`', '']

# 1. years ---------------------------------------------------------------------------------------
L += ['## 1. Years in the figures', '']
nb = json.load(open(args.notebook))
hits = []
for i, c in enumerate(nb['cells']):
    if c['cell_type'] != 'code':
        continue
    for ln in ''.join(c['source']).splitlines():
        if re.search(r'20(2[4-6])', ln) and re.search(r'year|between|query|Timestamp', ln, re.I):
            hits.append(f'- cell {i}: `{ln.strip()}`')
yc = p.dropna(subset=['class']).groupby('year').size()
last = m.pmc_dt.max()
L += [f'Latest article date in the run: {last.date()} (so {last.year} is a partial year).', '',
      'Articles x class rows per year (papers.csv), last years:', '', '```',
      yc.tail(6).to_string(), '```', '',
      'Year filters hard-coded in visualize.ipynb:', ''] + hits + ['',
      '**Finding.** Fig. 3/4 (and the overview bar plot) drop `year == 2025` by a hard-coded filter '
      '(written when 2025 was the incomplete year), so the complete year 2025 is missing while the '
      f'partial year {last.year} (to {last.date():%d %b}) is plotted. Fig. 10 uses 2004-2024 and Fig. 13 '
      'reuse years up to 2024, so the figures disagree on the time window. Fix: one constant '
      'LAST_FULL_YEAR = 2025 and keep years <= LAST_FULL_YEAR in every time series.', '']

# 2. shares --------------------------------------------------------------------------------------
L += ['## 2. Shares that should add to 100%', '']
CLS = ['MGED', 'RSGED', 'RSRA', 'WGSRA']
pc = p.dropna(subset=['class']).groupby('class').pmc_ID.nunique().reindex(CLS)
L += [f'- Fig. 1: class shares sum to {100 * (pc / pc.sum()).sum():.2f}%, but the denominator is '
      f'article x class ({pc.sum():,}), not articles ({m.pmc_ID.nunique():,}): '
      f'{(m.dropna(subset=["class"]).groupby("pmc_ID")["class"].nunique() > 1).sum():,} articles cite '
      'datasets of two or more classes. Text such as "half of the studies referred to MGED" needs '
      f'articles as denominator: MGED = {100 * pc["MGED"] / m.pmc_ID.nunique():.1f}% of articles vs '
      f'{100 * pc["MGED"] / pc.sum():.1f}% on the figure.']
for c in CLS:
    sub = p[p['class'] == c]
    rows_n, papers_n = len(sub), sub.pmc_ID.nunique()
    L.append(f'- Fig. 2 {c}: G + R = 100% by construction (pct_g = 1 - pct_r); the share is over '
             f'{rows_n:,} rows while the bar label says n = {papers_n:,} articles '
             f'({rows_n - papers_n:,} articles are both G and R in this class).')
pr = m.groupby('pmc_ID').reuse_role.agg(lambda s: ''.join(sorted(set(s))))
L.append(f'- Articles: primary only {100 * (pr == "G").mean():.2f}% + secondary only {100 * (pr == "R").mean():.2f}% '
         f'+ both {100 * (pr == "GR").mean():.2f}% = {100 * pr.isin(["G", "R", "GR"]).mean():.2f}%. The old abstract '
         '(35.3% + 64.7% + 3.9% = 103.9%) counted "both" inside the other two.')
acc = m.drop_duplicates('converted_accession').dropna(subset=['class'])
for c in CLS:
    s = acc[acc['class'] == c]
    L.append(f'- Fig. 5 {c}: reused {100 * (s.reuse_count >= 1).mean():.2f}% + never reused '
             f'{100 * (s.reuse_count == 0).mean():.2f}% = 100%.')
L.append('- visualize.ipynb cell 15 reindexes roles to G/R/B, but no row has role B, so the "both" column is always 0.')
L.append('')

# 3. consistency ---------------------------------------------------------------------------------
L += ['## 3. Consistency between tables', '']
nocls = m[m['class'].isna()]
gs = pd.read_csv(f'{args.data}/geo_series.csv' if __import__('os').path.exists(f'{args.data}/geo_series.csv') else 'data/geo_series.csv',
                 usecols=['Accession', 'Series Type'], low_memory=False)
st = (gs[gs.Accession.isin(set(nocls.converted_accession))]['Series Type'].fillna('missing')
      .value_counts().head(4).to_dict())
L += [f'- Pairs without class: {len(nocls):,} ({nocls.converted_accession.nunique():,} datasets, '
      f'{nocls.pmc_ID.nunique():,} articles), repositories: {nocls.repository.value_counts().to_dict()}; '
      f'example accessions: {", ".join(nocls.converted_accession.drop_duplicates().head(5))}. '
      f'GEO Series Type of these datasets: {st} '
      '(analyze.ipynb maps only array / high-throughput-sequencing series types to a class). '
      'They count in article totals but in no class figure.',
      f'- Datasets: {m.converted_accession.nunique():,} converted accessions, {len(acc):,} with a class '
      '(Fig. 5 total).',
      f'- papers.csv: {len(p):,} rows = distinct (article, repository, role, class); matrix pairs {len(m):,}.',
      f'- Every dataset counted once in Fig. 5 although one converted accession can carry several classes: '
      f'{(m.dropna(subset=["class"]).groupby("converted_accession")["class"].nunique() > 1).sum():,} such datasets '
      '(drop_duplicates keeps the first row).',
      f'- Pairs with role R and article before release (pub_delay < 0): '
      f'{((m.reuse_role == "R") & (pd.to_numeric(m.pub_delay, errors="coerce") < 0)).sum():,} '
      '(analyze.ipynb drops them, so this should be 0).', '']

# 4. NRI -----------------------------------------------------------------------------------------
tp = acc.time_public
r = acc[acc.reuse_count > 0]
L += ['## 4. NRI time normalisation', '',
      f'- time_public = (2026-01-01 - release date) / 365, clipped at 1/365 year. Articles run to {last.date()}, '
      f'so datasets released after the reference date get time_public = 1 day: {(tp <= 1 / 365 + 1e-9).sum():,} datasets '
      f'({(r.time_public <= 1 / 365 + 1e-9).sum():,} of them reused), and {(tp < 1).sum():,} have less than one year.',
      f'- Effect: max NRI {r.norm_reuse_count.max():,.0f}; mean NRI of reused datasets by class '
      + ', '.join(f'{c} {r[r["class"] == c].norm_reuse_count.mean():.2f} (median {r[r["class"] == c].norm_reuse_count.median():.2f})' for c in CLS)
      + '. The means are driven by the newest datasets.',
      '- Suggested: reference date = snapshot date of the article corpus and time_public at least 1 year '
      '(or report NRI only for datasets public >= 1 year).', '']
alt = acc.copy()
alt['tp2'] = ((last - pd.to_datetime(alt.repository_date, format='mixed', errors='coerce')).dt.days / 365).clip(lower=1)
alt['nri2'] = alt.reuse_count / alt.tp2
ra = alt[alt.reuse_count > 0]
L += ['With reference date = last article date and time_public >= 1 year, mean (median) NRI of reused datasets: '
      + ', '.join(f'{c} {ra[ra["class"] == c].nri2.mean():.2f} ({ra[ra["class"] == c].nri2.median():.2f})' for c in CLS) + '.', '']
open(args.out, 'w').write('\n'.join(L) + '\n')
print('\n'.join(L))
