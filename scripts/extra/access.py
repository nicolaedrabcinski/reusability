"""Analysis 5: restricted-access (dbGaP) SRA studies vs open ones.
A study is controlled when any of its runs has a dbGaP consent code other than 'public'.
Compares reuse (share reused, RI, NRI) overall and within human studies released 2009-2025.
Usage: access.py --datasets DIR/datasets.csv.gz --out DIR --label lca"""
import argparse, os
import numpy as np, pandas as pd
from scipy.stats import fisher_exact, mannwhitneyu
import matplotlib; matplotlib.use('Agg')
import matplotlib.pyplot as plt
ap = argparse.ArgumentParser()
ap.add_argument('--datasets', required=True); ap.add_argument('--out', required=True); ap.add_argument('--label', default='')
a = ap.parse_args(); os.makedirs(a.out, exist_ok=True)
d = pd.read_csv(a.datasets, low_memory=False)
d = d[d.repository.eq('SRA') & d.cls.notna() & d.release_year.between(2001, 2025) & d.controlled.notna()].copy()
d['access'] = np.where(d.controlled == 1, 'controlled (dbGaP)', 'open')
L = []
def out(s=''): L.append(str(s)); print(s, flush=True)
out(f'# Analysis 5: controlled-access SRA studies ({a.label})'); out()
def comp(x, name):
    t = x.groupby('access').agg(datasets=('RI', 'size'), reused_pct=('RI', lambda r: 100 * (r > 0).mean()),
                                mean_RI=('RI', 'mean'), median_NRI_reused=('NRI', lambda r: r[r > 0].median()),
                                median_samples=('n_samples', 'median'), median_year=('release_year', 'median'))
    c, o = x[x.access != 'open'], x[x.access == 'open']
    p_f = fisher_exact([[(c.RI > 0).sum(), (c.RI == 0).sum()], [(o.RI > 0).sum(), (o.RI == 0).sum()]])[1] if len(c) else np.nan
    p_m = mannwhitneyu(c.NRI, o.NRI)[1] if len(c) else np.nan
    out(f'## {name}'); out(); out(t.round(3).to_markdown()); out(f'Fisher p (reused at least once) = {p_f:.3g}; Mann-Whitney p (NRI) = {p_m:.3g}'); out()
    return t
t1 = comp(d, 'All SRA datasets')
h = d[(d.species_group == 'human') & d.release_year.between(2009, 2025)]
t2 = comp(h, 'Human studies released 2009-2025')
out(f'Controlled studies by class: {d[d.access != "open"].cls.value_counts().to_dict()}')
out(f'dbGaP accessions known for {d[d.access != "open"].sra_dbgap.notna().sum()} controlled studies.')
out('Caveat: the corpus finds SRA accessions in the text; papers that use controlled data usually cite the dbGaP study (phs...), which the accession search does not collect, so controlled-access reuse is undercounted.')
pd.concat({'all': t1, 'human_2009_2025': t2}).to_csv(f'{a.out}/access_dbgap.csv')
open(f'{a.out}/access_summary.md', 'w').write('\n'.join(L) + '\n')
fig, ax = plt.subplots(figsize=(6, 4.5))
x = np.arange(2); w = .38
for i, (nm, t) in enumerate((('All SRA', t1), ('Human, 2009-2025', t2))):
    ax.bar(x + (i - .5) * w, t.reindex(['open', 'controlled (dbGaP)']).reused_pct, w, color=['#0072B2', '#D55E00'][i], label=nm)
    for j, v in enumerate(t.reindex(['open', 'controlled (dbGaP)']).datasets):
        ax.text(j + (i - .5) * w, 1, f'n={int(v):,}', ha='center', va='bottom', fontsize=7, color='white', rotation=90)
ax.set_xticks(x, ['open', 'controlled (dbGaP)']); ax.set_ylabel('Datasets reused at least once, %'); ax.legend(frameon=False)
ax.spines[['top', 'right']].set_visible(False)
fig.tight_layout(); fig.savefig(f'{a.out}/fig_access.png', dpi=200)
