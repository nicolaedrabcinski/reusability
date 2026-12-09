"""Analysis 2: citations of the generator paper vs dataset reuse.
Dataset citations = the most-cited generator (G) paper of the dataset (OpenAlex cited_by_count,
Crossref is-referenced-by-count when available), also per year since that paper appeared.
Compares with RI / NRI by class: Spearman rho, overlap of the top 10%, reuse of low-cited datasets.
Usage: citations_reuse.py --variant lca --datasets DIR/datasets.csv.gz --cit ~/reusability_runs/citations --out DIR"""
import argparse, os
import numpy as np, pandas as pd
from scipy.stats import spearmanr
import matplotlib; matplotlib.use('Agg')
import matplotlib.pyplot as plt

ap = argparse.ArgumentParser()
ap.add_argument('--variant', default='lca'); ap.add_argument('--datasets', required=True)
ap.add_argument('--cit', required=True); ap.add_argument('--out', required=True); ap.add_argument('--roles-dir', default='data/roles_v2')
a = ap.parse_args(); os.makedirs(a.out, exist_ok=True)
COL = {'MGED': '#0072B2', 'RSGED': '#009E73', 'RSRA': '#E69F00', 'WGSRA': '#CC79A7'}
REF = pd.Timestamp('2026-11-19')
m = pd.read_csv(f'{a.roles_dir}/{a.variant}/metadata_matrix_filtered.csv', usecols=['pmc_ID', 'converted_accession', 'reuse_role', 'pmc_date'])
g = m[m.reuse_role == 'G'].drop_duplicates(['pmc_ID', 'converted_accession']).copy()
oa = pd.read_csv(f'{a.cit}/openalex.csv', dtype={'pmcid': str}).sort_values('openalex_count', ascending=False).drop_duplicates('pmcid')
g['openalex'] = g.pmc_ID.map(oa.set_index('pmcid').openalex_count)
src = ['openalex']
if os.path.exists(f'{a.cit}/crossref.csv'):
    ic = pd.read_csv(f'{a.cit}/idconv.csv', dtype=str)
    cr = pd.read_csv(f'{a.cit}/crossref.csv', dtype={'doi': str}).drop_duplicates('doi')
    x = ic.merge(cr, on='doi', how='inner').drop_duplicates('pmcid').set_index('pmcid').crossref_count
    if x.notna().sum() > 1000:
        g['crossref'] = g.pmc_ID.map(x); src.append('crossref')
age = ((REF - pd.to_datetime(g.pmc_date, errors='coerce')).dt.days / 365.25).clip(lower=1)
for s in src: g[s + '_per_year'] = g[s] / age
agg = g.groupby('converted_accession')[[c for s in src for c in (s, s + '_per_year')]].max()
d = pd.read_csv(a.datasets, low_memory=False, index_col='accession')
d = d[d.cls.notna() & d.release_year.between(2001, 2025)].join(agg, how='left')
L = []
def out(s=''): L.append(str(s)); print(s, flush=True)
out(f'# Analysis 2: citations of the generator paper vs reuse ({a.variant})'); out()
out(f'Datasets: {len(d):,}; with a generator paper: {(d.n_gen > 0).sum():,}; with OpenAlex count: {d.openalex.notna().sum():,}'
    + (f'; with Crossref count: {d.crossref.notna().sum():,}' if 'crossref' in src else '; Crossref not ready yet'))
out()
rows = []
for c in list(COL) + ['all']:
    x = d if c == 'all' else d[d.cls == c]
    for s in src:
        y = x.dropna(subset=[s])
        q = y[s].quantile(.9); qr = y.RI.quantile(.9)
        topR = y[y.RI >= max(qr, 1)]
        rows.append({'class': c, 'source': s, 'n': len(y), 'rho RI~citations': spearmanr(y[s], y.RI)[0],
                     'rho NRI~citations/yr': (lambda z: spearmanr(z[s + '_per_year'], z.NRI)[0])(y.dropna(subset=[s + '_per_year'])),
                     'top-RI datasets whose paper is in top 10% cited, %': 100 * (topR[s] >= q).mean(),
                     'reused datasets with paper below median citations, %': 100 * (y[y.RI > 0][s] < y[s].median()).mean(),
                     'median citations, reused': y[y.RI > 0][s].median(), 'median citations, never reused': y[y.RI == 0][s].median()})
t = pd.DataFrame(rows)
out(t.round(3).to_markdown(index=False)); out()
out('Top-RI = datasets in the top 10% of RI within the class (at least RI 1).'); out()
t.to_csv(f'{a.out}/citations_reuse.csv', index=False)
d[['cls', 'RI', 'NRI'] + [c for s in src for c in (s, s + '_per_year')]].to_csv(f'{a.out}/citations_reuse_datasets.csv.gz')
open(f'{a.out}/citations_reuse_summary.md', 'w').write('\n'.join(L) + '\n')

s = src[-1]
fig, ax = plt.subplots(1, 4, figsize=(16, 4.3), sharey=True)
for i, c in enumerate(COL):
    y = d[(d.cls == c)].dropna(subset=[s])
    ax[i].hexbin(np.log10(y[s] + 1), np.log10(y.RI + 1), gridsize=35, bins='log', cmap='Greys', mincnt=1)
    r = spearmanr(y[s], y.RI)[0]
    ax[i].set_title(f'{c}  (rho = {r:.2f})', color=COL[c], fontweight='bold', loc='left')
    ax[i].set_xlabel(f'log10({s} citations of generator paper + 1)')
    ax[i].spines[['top', 'right']].set_visible(False)
ax[0].set_ylabel('log10(RI + 1)')
fig.tight_layout(); fig.savefig(f'{a.out}/fig_citations_reuse.png', dpi=200)
