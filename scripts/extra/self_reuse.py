"""Analysis 4: self-reuse vs reuse by other groups.
A reuse pair (paper R, dataset D) is self-reuse when an author of R also appears among
the dataset's owners: authors (PubMed) of D's generator (G) papers plus, for GEO, the
people named in the series. Names match on surname + first initial (as in pair_signals.py);
'strict' needs two shared names. Chance level: owners shuffled across datasets of the same class.
Usage: self_reuse.py --variant lca --out DIR [--roles-dir data/roles_v2] [--rc data/reuse_check]"""
import argparse, os, re, unicodedata
import numpy as np, pandas as pd
import matplotlib; matplotlib.use('Agg')
import matplotlib.pyplot as plt

ap = argparse.ArgumentParser()
ap.add_argument('--variant', default='lca'); ap.add_argument('--out', required=True)
ap.add_argument('--roles-dir', default='data/roles_v2'); ap.add_argument('--rc', default='data/reuse_check')
a = ap.parse_args(); os.makedirs(a.out, exist_ok=True)
COL = {'MGED': '#0072B2', 'RSGED': '#009E73', 'RSRA': '#E69F00', 'WGSRA': '#CC79A7'}
def norm(s):
    s = unicodedata.normalize('NFKD', str(s))
    return re.sub(r'[^a-z]', '', ''.join(c for c in s if not unicodedata.combining(c)).lower())
def key_geo(n):
    p = n.split('|')
    return (norm(p[2]), norm(p[0])[:1]) if len(p) >= 3 and norm(p[2]) else None
def key_pubmed(n):
    t = n.split()
    return (norm(' '.join(t[:-1])), norm(t[-1])[:1]) if len(t) >= 2 else None

m = pd.read_csv(f'{a.roles_dir}/{a.variant}/metadata_matrix_filtered.csv', usecols=['pmc_ID', 'converted_accession', 'repository', 'class', 'reuse_role', 'pmc_date', 'repository_date'])
m = m[m['class'].notna()].drop_duplicates(['pmc_ID', 'converted_accession'])
pm = {}
for f in ('pmc_pmid.csv', 'pmc_pmid_sra.csv'):
    t = pd.read_csv(f'{a.rc}/{f}', dtype=str).dropna(); pm.update(zip(t.pmc_ID, t.pmid))
au = pd.read_csv(f'{a.rc}/pubmed_authors.csv.gz', dtype=str).dropna()
pk = {p: frozenset(k for k in map(key_pubmed, s.split(';')) if k) for p, s in zip(au.pmid, au.authors)}
gn = pd.read_csv(f'{a.rc}/geo_contributors.csv.gz', dtype=str).dropna()
gk = {g.replace('E-GEOD-', 'GSE'): {k for k in map(key_geo, s.split(';')) if k} for g, s in zip(gn.gse, gn.names)}
m['authors'] = m.pmc_ID.map(pm).map(pk)
owners = {}
for acc, au_ in zip(m.converted_accession[m.reuse_role == 'G'], m.authors[m.reuse_role == 'G']):
    if isinstance(au_, frozenset): owners.setdefault(acc, set()).update(au_)
for acc in m.converted_accession.unique():
    g = gk.get(acc.replace('E-GEOD-', 'GSE'))
    if g: owners.setdefault(acc, set()).update(g)
R = m[m.reuse_role == 'R'].copy()
R['owners'] = R.converted_accession.map(owners)
ok = R.authors.map(lambda x: isinstance(x, frozenset) and len(x) > 0) & R.owners.map(lambda x: isinstance(x, set) and len(x) > 0)
L = []
def out(s=''): L.append(str(s)); print(s, flush=True)
out(f'# Analysis 4: self-reuse ({a.variant})'); out()
out(f'Reuse pairs: {len(R):,}; with reusing-paper authors and dataset owners known: {ok.sum():,} ({ok.mean():.1%})')
R = R[ok].copy()
R['shared'] = [len(x & y) for x, y in zip(R.authors, R.owners)]
rng = np.random.default_rng(1)
R['shared_null'] = 0
for c, g in R.groupby('class'):
    sh = g.owners.values[rng.permutation(len(g))]
    R.loc[g.index, 'shared_null'] = [len(x & y) for x, y in zip(g.authors, sh)]
R['self'] = R.shared >= 1; R['self_strict'] = R.shared >= 2
t = R.groupby('class').agg(pairs=('self', 'size'), self_pct=('self', 'mean'), self_strict_pct=('self_strict', 'mean'),
                           chance_pct=('shared_null', lambda x: (x >= 1).mean()), chance_strict_pct=('shared_null', lambda x: (x >= 2).mean()))
t.loc['all'] = [len(R), R.self.mean(), R.self_strict.mean(), (R.shared_null >= 1).mean(), (R.shared_null >= 2).mean()]
for c in t.columns[1:]: t[c] = 100 * t[c]
out(); out('## Share of reuse pairs that are self-reuse, %'); out(); out(t.round(2).to_markdown()); out()
d = R.groupby(['converted_accession', 'class']).agg(RI=('pmc_ID', 'nunique'), RI_self=('self', 'sum')).reset_index()
d['RI_other'] = d.RI - d.RI_self
out(f'Reused datasets (with author data): {len(d):,}; reused only by the owners: {(d.RI_other == 0).mean():.1%}; '
    f'by at least one other group: {(d.RI_other > 0).mean():.1%}')
top = d.nlargest(100, 'RI'); topo = d.nlargest(100, 'RI_other')
out(f'Top-100 datasets by RI that stay in the top 100 when self-reuse is removed: {top.converted_accession.isin(topo.converted_accession).sum()}')
out(f'Self-reuse share among top-100 datasets: {top.RI_self.sum() / top.RI.sum():.1%}'); out()
R['years'] = ((pd.to_datetime(R.pmc_date, errors='coerce') - pd.to_datetime(R.repository_date, errors='coerce')).dt.days / 365.25).clip(lower=0)
R['ybin'] = pd.cut(R.years, [-.01, 1, 2, 3, 5, 8, 100], labels=['0-1', '1-2', '2-3', '3-5', '5-8', '>8']).astype(str)
yb = R[R.ybin != 'nan'].groupby(['ybin', 'class']).self.mean().unstack() * 100
yb = yb.reindex(['0-1', '1-2', '2-3', '3-5', '5-8', '>8'])
out('## Self-reuse share by years from release to the reusing paper, %'); out(); out(yb.round(1).to_markdown()); out()
t.to_csv(f'{a.out}/self_reuse_by_class.csv'); yb.to_csv(f'{a.out}/self_reuse_by_years.csv')
d.to_csv(f'{a.out}/self_reuse_datasets.csv.gz', index=False)
open(f'{a.out}/self_reuse_summary.md', 'w').write('\n'.join(L) + '\n')

fig, ax = plt.subplots(1, 2, figsize=(13, 5.5))
cl = list(COL); x = np.arange(len(cl))
ax[0].bar(x - .2, t.loc[cl, 'self_pct'], .38, color=[COL[c] for c in cl], label='at least 1 shared author')
ax[0].bar(x + .2, t.loc[cl, 'self_strict_pct'], .38, color=[COL[c] for c in cl], alpha=.5, label='at least 2 shared authors')
ax[0].scatter(x - .2, t.loc[cl, 'chance_pct'], marker='_', s=300, color='#333', zorder=3, label='chance (shuffled owners)')
ax[0].set_xticks(x, cl); ax[0].set_ylabel('Reuse pairs that are self-reuse, %'); ax[0].legend(frameon=False, fontsize=8)
ax[0].set_title('A  Self-reuse by class', loc='left', fontweight='bold')
for c in cl:
    ax[1].plot(range(len(yb)), yb[c], '-o', color=COL[c], lw=2, ms=5, label=c)
ax[1].set_xticks(range(len(yb)), yb.index); ax[1].set_xlabel('Years from release to the reusing paper'); ax[1].set_ylabel('Self-reuse, %')
ax[1].legend(frameon=False); ax[1].set_title('B  Self-reuse fades with time', loc='left', fontweight='bold')
for z in ax: z.spines[['top', 'right']].set_visible(False)
fig.tight_layout(); fig.savefig(f'{a.out}/fig_self_reuse.png', dpi=200)
