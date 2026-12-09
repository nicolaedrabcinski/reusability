"""Analysis 3: time from public release to the first reuse, by class.
Kaplan-Meier on datasets with a class released 2001-2025: event = first reusing (R)
paper with a publication date; censored at the corpus end (2026-11-19).
Datasets whose only reuse papers have no date are excluded (event time unknown).
Usage: time_to_reuse.py --datasets DIR/datasets.csv.gz --out DIR --label lca"""
import argparse, os
import numpy as np, pandas as pd
import matplotlib; matplotlib.use('Agg')
import matplotlib.pyplot as plt

ap = argparse.ArgumentParser()
ap.add_argument('--datasets', required=True); ap.add_argument('--out', required=True); ap.add_argument('--label', default='')
a = ap.parse_args(); os.makedirs(a.out, exist_ok=True)
REF = pd.Timestamp('2026-11-19')
COL = {'MGED': '#0072B2', 'RSGED': '#009E73', 'RSRA': '#E69F00', 'WGSRA': '#CC79A7'}
d = pd.read_csv(a.datasets, low_memory=False, parse_dates=['release', 'first_reuse'])
d = d[d.cls.notna() & d.release_year.between(2001, 2025)].copy()
L = []
def out(s=''): L.append(str(s)); print(s, flush=True)
nodate = d.first_reuse.isna() & (d.RI > 0)
out(f'# Analysis 3: time to first reuse ({a.label})'); out()
out(f'Datasets: {len(d):,}; excluded because all reuse papers lack a date: {nodate.sum():,}')
d = d[~nodate]
d['event'] = d.first_reuse.notna()
end = d.first_reuse.where(d.event, REF)
d['t'] = ((end - d.release).dt.days / 365.25).clip(lower=0)
out(f'Reuse dated before release (set to 0): {((end - d.release).dt.days < 0).sum():,}'); out()

def km(t, e):
    o = np.argsort(t); t, e = np.asarray(t)[o], np.asarray(e)[o]
    ut, idx = np.unique(t, return_index=True)
    n_at = len(t) - idx
    ev = np.add.reduceat(e.astype(int), idx)
    s = np.cumprod(1 - ev / n_at)
    return ut, s
def at(ut, s, x):
    i = np.searchsorted(ut, x, side='right') - 1
    return 1.0 if i < 0 else s[i]
rows = []
curves = {}
for c in COL:
    g = d[d.cls == c]
    ut, s = km(g.t.values, g.event.values); curves[c] = (ut, s)
    med = ut[np.argmax(s <= 0.5)] if (s <= 0.5).any() else np.nan
    r = g[g.event]
    rows.append({'class': c, 'datasets': len(g), 'reused': int(g.event.sum()),
                 'KM reused by 1 y, %': 100 * (1 - at(ut, s, 1)), 'by 2 y, %': 100 * (1 - at(ut, s, 2)),
                 'by 5 y, %': 100 * (1 - at(ut, s, 5)), 'by 10 y, %': 100 * (1 - at(ut, s, 10)),
                 'KM median, y': med, 'median among reused, y': r.t.median(),
                 'IQR among reused': f'{r.t.quantile(.25):.1f}-{r.t.quantile(.75):.1f}'})
t = pd.DataFrame(rows).set_index('class')
out('## Kaplan-Meier, by class'); out(); out(t.round(2).to_markdown()); out()

# cohort view: share reused within 2 years of release, by release year (cohorts with 2 full years of follow-up)
d['within2'] = d.event & (d.t <= 2)
gc = d[d.release <= REF - pd.Timedelta(days=731)].groupby(['release_year', 'cls']).within2
coh = (gc.mean().unstack() * 100).where(gc.size().unstack() >= 100)  # cohorts of at least 100 datasets
out('## Share reused within 2 years, by release year (%; cohorts with at least 100 datasets)'); out(); out(coh.round(1).to_markdown()); out()
t.to_csv(f'{a.out}/time_to_reuse_km.csv'); coh.to_csv(f'{a.out}/time_to_reuse_cohorts.csv')
open(f'{a.out}/time_to_reuse_summary.md', 'w').write('\n'.join(L) + '\n')

fig, ax = plt.subplots(1, 2, figsize=(13, 5.5))
for c, (ut, s) in curves.items():
    ax[0].step(np.r_[0, ut], 100 * (1 - np.r_[1, s]), where='post', color=COL[c], lw=2, label=c)
ax[0].set_xlim(0, 12); ax[0].set_xlabel('Years since public release'); ax[0].set_ylabel('Datasets reused at least once, % (Kaplan-Meier)')
ax[0].set_title('A  Time to first reuse', loc='left', fontweight='bold'); ax[0].legend(frameon=False)
for c in COL:
    if c in coh:
        ax[1].plot(coh.index, coh[c], '-o', color=COL[c], lw=2, ms=4, label=c)
ax[1].set_xlabel('Release year'); ax[1].set_ylabel('Reused within 2 years of release, %')
ax[1].set_title('B  Speed of first reuse by release cohort', loc='left', fontweight='bold')
for x in ax: x.spines[['top', 'right']].set_visible(False); x.grid(axis='y', color='#eee')
fig.tight_layout(); fig.savefig(f'{a.out}/fig_time_to_reuse.png', dpi=200)
