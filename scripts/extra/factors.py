"""Analysis 1: what predicts dataset reuse.
Datasets with a class, released 2001-2025. Two models with the same predictors
(class, log10 samples, species group, platform family, release period):
  logistic: reused at least once (RI > 0), years public as a covariate;
  negative binomial: RI with offset log(years public).
SRA-only NB model adds log10 bases per sample (a proxy for compute needed).
Usage: factors.py --datasets DIR/datasets.csv.gz --out DIR --label lca"""
import argparse, os, re
import numpy as np, pandas as pd
import statsmodels.formula.api as smf
import matplotlib; matplotlib.use('Agg')
import matplotlib.pyplot as plt

ap = argparse.ArgumentParser()
ap.add_argument('--datasets', required=True); ap.add_argument('--out', required=True); ap.add_argument('--label', default='')
a = ap.parse_args(); os.makedirs(a.out, exist_ok=True)
COL = {'MGED': '#0072B2', 'RSGED': '#009E73', 'RSRA': '#E69F00', 'WGSRA': '#CC79A7'}
d = pd.read_csv(a.datasets, low_memory=False)
d = d[d.cls.notna() & d.release_year.between(2001, 2025) & d.n_samples.notna()].copy()
d['log10_samples'] = np.log10(d.n_samples.clip(lower=1))
d['period'] = pd.cut(d.release_year, [2000, 2008, 2012, 2016, 2020, 2025],
                     labels=['2001-08', '2009-12', '2013-16', '2017-20', '2021-25']).astype(str)
d['reused'] = (d.RI > 0).astype(int)
d['log_exposure'] = np.log(d.years_public)
for c in ('platform', 'species_group'):
    vc = d[c].value_counts(); d[c] = d[c].where(d[c].map(vc) >= 300, 'other')
L = []
def out(s=''): L.append(str(s)); print(s, flush=True)
out(f'# Analysis 1: predictors of dataset reuse ({a.label})'); out()
out(f'Datasets: {len(d):,} (class known, released 2001-2025, sample count known); reused: {d.reused.mean():.1%}')
out()

def desc(col, order=None):
    t = d.groupby(col, observed=True).agg(n=('RI', 'size'), reused=('reused', 'mean'),
                                           mean_RI=('RI', 'mean'), median_NRI_reused=('NRI', lambda x: x[x > 0].median()))
    out(f'## By {col}'); out(); out(t.round(3).to_markdown()); out()
    return t
d['samples_bin'] = pd.cut(d.n_samples, [0, 3, 6, 12, 24, 48, 96, 1e9], labels=['1-3', '4-6', '7-12', '13-24', '25-48', '49-96', '>96']).astype(str)
for c in ('cls', 'samples_bin', 'species_group', 'platform', 'period'):
    desc(c)

F = ("C(cls, Treatment('MGED')) + log10_samples + C(species_group, Treatment('human')) + "
     "C(platform, Treatment('Illumina')) + C(period, Treatment('2013-16'))")
def table(res, name):
    ci = res.conf_int(); t = pd.DataFrame({'ratio': np.exp(res.params), 'lo': np.exp(ci[0]), 'hi': np.exp(ci[1]), 'p': res.pvalues})
    t = t.drop(index=[i for i in t.index if i in ('Intercept', 'alpha', 'log_exposure')])
    t.index = [re.sub(r"C\((\w+), Treatment\('[^']+'\)\)\[T\.(.+)\]", r'\1: \2', i) for i in t.index]
    t.to_csv(f'{a.out}/factors_{name}.csv'); return t
def nbfit(formula, data, offset):
    """Negative binomial GLM; alpha chosen by profile likelihood on a grid (direct NB MLE can
    run to alpha -> 0 with a singular Hessian on this data)."""
    import statsmodels.api as sm
    best = None
    for al in (0.25, 0.5, 0.75, 1, 1.5, 2, 2.5, 3, 4, 5, 7):
        r = smf.glm(formula, data, offset=offset, family=sm.families.NegativeBinomial(alpha=al)).fit()
        if best is None or r.llf > best.llf:
            best = r; best.alpha_ = al
    return best
lg = smf.logit(f'reused ~ {F} + log_exposure', d).fit(disp=0, maxiter=200)
nb = nbfit(f'RI ~ {F}', d, d.log_exposure)
tl, tn = table(lg, 'logit'), table(nb, 'nb')
out('## Models (reference: MGED, human, Illumina, released 2013-16)'); out()
both = tl.add_prefix('OR_').join(tn.add_prefix('IRR_'))
out(both.round(3).to_markdown()); out()
out(f'Logit pseudo-R2 {lg.prsquared:.3f}; NB alpha {nb.alpha_} (profile); n = {int(nb.nobs):,}')
out('OR = odds of being reused at least once; IRR = ratio of expected RI per year public.'); out()

s = d[d.repository.eq('SRA') & d.sra_bases.gt(0) & d.sra_n_biosamples.gt(0)].copy()
s['log10_bases_per_sample'] = np.log10(s.sra_bases / s.sra_n_biosamples)
nbs = nbfit(("RI ~ C(cls, Treatment('RSRA')) + log10_samples + log10_bases_per_sample + "
                           "C(species_group, Treatment('human')) + C(period, Treatment('2013-16'))"), s,
                           s.log_exposure)
ts = table(nbs, 'nb_sra')
out('## SRA only, with data volume per sample (proxy for compute)'); out()
out(ts.round(3).to_markdown()); out(f'n = {int(nbs.nobs):,}'); out()
open(f'{a.out}/factors_summary.md', 'w').write('\n'.join(L) + '\n')

# Figure: A share reused by sample-size bin and class; B IRR forest
fig, ax = plt.subplots(1, 2, figsize=(13, 6.5), gridspec_kw={'width_ratios': [1, 1.3]})
bins = ['1-3', '4-6', '7-12', '13-24', '25-48', '49-96', '>96']
for c, col in COL.items():
    t = d[d.cls == c].groupby('samples_bin').reused.mean().reindex(bins)
    ax[0].plot(range(len(bins)), t.values * 100, '-o', color=col, lw=2, ms=6, label=c)
ax[0].set_xticks(range(len(bins)), bins); ax[0].set_xlabel('Samples in dataset'); ax[0].set_ylabel('Datasets reused at least once, %')
ax[0].legend(frameon=False); ax[0].set_title('A  Reuse by sample size', loc='left', fontweight='bold')
t = tn.iloc[::-1]; y = np.arange(len(t))
t.index = [i.replace('cls: ', 'class: ').replace('species_group: ', 'species: ').replace('log10_samples', 'samples (per 10-fold)') for i in t.index]
ax[1].axvline(1, color='#999', lw=1)
ax[1].errorbar(t.ratio, y, xerr=[t.ratio - t.lo, t.hi - t.ratio], fmt='o', color='#333', ms=5, capsize=0, lw=1.5)
ax[1].set_yticks(y, t.index, fontsize=8); ax[1].set_xscale('log'); ax[1].set_xticks([0.2, 0.3, 0.5, 1, 2, 3], ['0.2', '0.3', '0.5', '1', '2', '3']); ax[1].minorticks_off(); ax[1].set_xlabel('Rate ratio of RI per year (negative binomial, 95% CI)')
ax[1].set_title('B  Multivariable model', loc='left', fontweight='bold')
for x in ax: x.spines[['top', 'right']].set_visible(False)
fig.tight_layout(); fig.savefig(f'{a.out}/fig_factors.png', dpi=200)
