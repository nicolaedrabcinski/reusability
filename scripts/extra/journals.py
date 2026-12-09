"""Analysis 6: journals and fields with the most secondary analysis.
A paper is secondary when it reuses at least one dataset (role R). Fields: NLM Catalog broad
subject headings of the journal (a journal with several headings counts in each).
Usage: journals.py --variant lca --fields journal_fields.csv --out DIR [--min-papers 300]"""
import argparse, os
import numpy as np, pandas as pd
import matplotlib; matplotlib.use('Agg')
import matplotlib.pyplot as plt
ap = argparse.ArgumentParser()
ap.add_argument('--variant', default='lca'); ap.add_argument('--fields', required=True); ap.add_argument('--out', required=True)
ap.add_argument('--roles-dir', default='data/roles_v2'); ap.add_argument('--min-papers', type=int, default=300)
a = ap.parse_args(); os.makedirs(a.out, exist_ok=True)
m = pd.read_csv(f'{a.roles_dir}/{a.variant}/metadata_matrix_filtered.csv', usecols=['pmc_ID', 'journal', 'reuse_role'])
p = m.groupby('pmc_ID').agg(journal=('journal', 'first'), secondary=('reuse_role', lambda r: (r == 'R').any()))
L = []
def out(s=''): L.append(str(s)); print(s, flush=True)
out(f'# Analysis 6: journals and fields ({a.variant})'); out()
out(f'Papers: {len(p):,}; secondary: {p.secondary.mean():.1%}; journals: {p.journal.nunique():,}'); out()
j = p.groupby('journal').agg(papers=('secondary', 'size'), secondary=('secondary', 'sum'))
j['secondary_pct'] = 100 * j.secondary / j.papers
out('## Top 20 journals by number of secondary papers'); out(); out(j.nlargest(20, 'secondary').round(1).to_markdown()); out()
big = j[j.papers >= a.min_papers]
out(f'## Top 20 journals by share of secondary papers (at least {a.min_papers} papers)'); out(); out(big.nlargest(20, 'secondary_pct').round(1).to_markdown()); out()
out(f'## Bottom 10 by share (at least {a.min_papers} papers)'); out(); out(big.nsmallest(10, 'secondary_pct').round(1).to_markdown()); out()
f = pd.read_csv(a.fields).drop_duplicates('journal').set_index('journal')
p['field'] = p.journal.map(f.broad_headings).fillna('').str.split(';')
out(f'Papers in journals with NLM headings: {(p.field.str.len() > 0).mul(p.field.map(lambda x: x != [""])).mean():.1%}')
e = p.explode('field'); e = e[e.field.fillna('') != '']
fl = e.groupby('field').agg(papers=('secondary', 'size'), secondary=('secondary', 'sum'))
fl['secondary_pct'] = 100 * fl.secondary / fl.papers
fl = fl[fl.papers >= 500].sort_values('secondary_pct', ascending=False)
out(); out('## Fields (NLM broad headings, at least 500 papers)'); out(); out(fl.round(1).to_markdown()); out()
j.to_csv(f'{a.out}/journals_secondary.csv'); fl.to_csv(f'{a.out}/fields_secondary.csv')
open(f'{a.out}/journals_summary.md', 'w').write('\n'.join(L) + '\n')
fig, ax = plt.subplots(1, 2, figsize=(14, 7))
t = j.nlargest(20, 'secondary').iloc[::-1]
ax[0].barh(t.index, t.papers - t.secondary, color='#bbbbbb', label='primary only')
ax[0].barh(t.index, t.secondary, left=t.papers - t.secondary, color='#0072B2', label='secondary')
ax[0].set_xlabel('Papers'); ax[0].legend(frameon=False, loc='lower right'); ax[0].set_title('A  Journals with most secondary papers', loc='left', fontweight='bold')
t = fl.head(25).iloc[::-1]
ax[1].barh(t.index, t.secondary_pct, color='#0072B2')
ax[1].axvline(100 * p.secondary.mean(), color='#333', lw=1, ls='--')
for y, (v, n) in enumerate(zip(t.secondary_pct, t.papers)): ax[1].text(v + .5, y, f'{v:.0f}% (n={n:,})', va='center', fontsize=7)
ax[1].set_xlabel('Secondary papers, %'); ax[1].set_title('B  Fields by share of secondary papers', loc='left', fontweight='bold')
for z in ax: z.spines[['top', 'right']].set_visible(False); z.tick_params(axis='y', labelsize=8)
fig.tight_layout(); fig.savefig(f'{a.out}/fig_journals.png', dpi=200)
