"""One table with every number the manuscript reports, computed from the frozen run.

Usage (from the repository root):
  .venv/bin/python scripts/manuscript_numbers.py \
      --variant heuristic=data --variant lca=data/roles_v2/lca ... --out data/manuscript_numbers

Each --variant NAME=DIR points at a directory with metadata_matrix_filtered.csv and papers.csv
(DIR=data is the frozen run itself). Numbers that do not depend on roles (corpus, raw matrix)
are computed once. Definitions follow visualize.ipynb, so a number here equals the number on the
figure it belongs to; where the manuscript text uses a different definition, the row says so.

Writes OUT/manuscript_numbers.csv (one row per number, one column per variant),
OUT/manuscript_numbers.md (the same, readable), OUT/yearly_secondary_share.csv (Fig. 3/4 series),
OUT/top10_datasets_<variant>.csv.
"""
import argparse
import glob
import os
import re

import numpy as np
import pandas as pd

ap = argparse.ArgumentParser()
ap.add_argument('--variant', action='append', required=True, help='NAME=DIR')
ap.add_argument('--raw', default='data/metadata_matrix_raw.csv')
ap.add_argument('--work', default='work', help='Nextflow work dir with the parse_archive logs')
ap.add_argument('--out', default='data/manuscript_numbers')
ap.add_argument('--last-full-year', type=int, default=2025, help='last complete publication year')
args = ap.parse_args()
os.makedirs(args.out, exist_ok=True)

CLS = ['MGED', 'RSGED', 'RSRA', 'WGSRA']
rows = []   # dicts: id, section, description, definition, variant -> value


def add(rid, section, desc, value, variant='all', definition=''):
    rows.append(dict(id=rid, section=section, description=desc, definition=definition,
                     variant=variant, value=value))


# ---- corpus (role independent) ---------------------------------------------------------------
pat = re.compile(r'^(\S+): (\d+) articles parsed')
per_archive = {}
for f in glob.glob(f'{args.work}/*/*/.command.out'):
    for line in open(f, errors='replace'):
        mm = pat.match(line)
        if mm:
            per_archive[mm.group(1)] = int(mm.group(2))
add('corpus_archives', 'Corpus', 'Europe PMC OA archives parsed', len(per_archive),
    definition='distinct archive names with an "articles parsed" line in work/*/*/.command.out')
add('corpus_articles', 'Corpus', 'Full-text OA articles parsed', sum(per_archive.values()),
    definition='sum of "articles parsed" over archives (one value per archive)')

pf = pd.read_csv('data/pre_filter_matrix.csv', usecols=['pmc_id', 'accession'])
add('regex_papers', 'Corpus', 'Articles whose text matched a GEO/SRA accession pattern', pf.pmc_id.nunique(),
    definition='data/pre_filter_matrix.csv, distinct pmc_id (before matching to GEO/SRA records)')
add('regex_accessions', 'Corpus', 'Distinct accession strings matched', pf.accession.nunique())
raw = pd.read_csv(args.raw, usecols=['journal', 'pmc_ID', 'accession', 'converted_accession', 'repository'],
                  low_memory=False)
add('raw_papers', 'Corpus', 'Articles citing an accession found in GEO/SRA (before role filters)', raw.pmc_ID.nunique(),
    definition='metadata_matrix_raw.csv, distinct pmc_ID')
add('raw_accessions', 'Corpus', 'Distinct accessions mentioned (before filters)', raw.accession.nunique())
add('raw_pairs', 'Corpus', 'Article x accession rows (before filters)', len(raw))

# ---- per variant ----------------------------------------------------------------------------
yearly_all, variants = [], []
for spec in args.variant:
    name, d = spec.split('=', 1)
    variants.append(name)
    m = pd.read_csv(f'{d}/metadata_matrix_filtered.csv', low_memory=False)
    p = pd.read_csv(f'{d}/papers.csv')
    m['pmc_dt'] = pd.to_datetime(m.pmc_date, errors='coerce')
    A = lambda rid, sec, desc, val, definition='': add(rid, sec, desc, val, name, definition)

    A('papers', 'Corpus', 'Articles after filters', m.pmc_ID.nunique(),
      'metadata_matrix_filtered.csv, distinct pmc_ID')
    A('pairs', 'Corpus', 'Article x dataset pairs after filters', len(m))
    A('accessions', 'Corpus', 'Distinct accessions after filters', m.accession.nunique())
    A('datasets_all', 'Corpus', 'Distinct datasets (converted accession) after filters', m.converted_accession.nunique())
    A('journals', 'Corpus', 'Journals after filters', m.journal.nunique())
    A('year_min', 'Corpus', 'First publication date', str(m.pmc_dt.min().date()))
    A('year_max', 'Corpus', 'Last publication date', str(m.pmc_dt.max().date()))

    # paper-level roles over all classes (abstract / Fig. 1 text: primary, secondary, both)
    pr = m.groupby('pmc_ID').reuse_role.agg(lambda s: ''.join(sorted(set(s))))
    n = len(pr)
    for code, lab in [('G', 'primary only'), ('R', 'secondary only'), ('GR', 'both')]:
        A(f'papers_{lab.replace(" ", "_")}', 'Roles (articles)', f'Articles {lab}', int((pr == code).sum()))
        A(f'papers_{lab.replace(" ", "_")}_pct', 'Roles (articles)', f'Articles {lab}, %', round(100 * (pr == code).mean(), 2),
          'share of all filtered articles; the three shares sum to 100%')
    A('papers_any_secondary_pct', 'Roles (articles)', 'Articles with any secondary analysis, %',
      round(100 * pr.str.contains('R').mean(), 2), 'secondary only + both')
    A('pairs_secondary_pct', 'Roles (pairs)', 'Pairs labelled secondary (R), %', round(100 * (m.reuse_role == 'R').mean(), 2))

    # Fig. 1: articles per class, share of article x class
    pc = p.dropna(subset=['class']).groupby('class').pmc_ID.nunique().reindex(CLS)
    for c in CLS:
        A(f'fig1_papers_{c}', 'Fig. 1', f'Articles mentioning {c}', int(pc[c]))
        A(f'fig1_share_{c}', 'Fig. 1', f'Share of article x class, {c}, %', round(100 * pc[c] / pc.sum(), 2),
          'denominator = sum over classes (an article with two classes counts twice), as on the figure')
    A('fig1_article_class_total', 'Fig. 1', 'Article x class total (Fig. 1 n)', int(pc.sum()))
    A('fig1_papers_without_class', 'Fig. 1', 'Articles whose datasets have no class', int(m[m['class'].isna()].pmc_ID.nunique()))

    # Fig. 2: secondary share per class
    tot_r = tot = 0
    for c in CLS:
        sub = p[p['class'] == c]
        A(f'fig2_secondary_rows_{c}', 'Fig. 2', f'Secondary share, {c}, % (as plotted)', round(100 * (sub.reuse_role == 'R').mean(), 2),
          'papers.csv rows: an article with G and R in one class is one G row and one R row')
        a = m[m['class'] == c].groupby('pmc_ID').reuse_role.agg(lambda s: ''.join(sorted(set(s))))
        A(f'fig2_secondary_any_{c}', 'Fig. 2', f'Articles with any secondary use, {c}, %', round(100 * a.str.contains('R').mean(), 2),
          'distinct articles in the class')
        A(f'fig2_both_{c}', 'Fig. 2', f'Articles both primary and secondary, {c}, %', round(100 * (a == 'GR').mean(), 2))
        A(f'fig2_n_{c}', 'Fig. 2', f'Articles, {c} (bar label n)', int(sub.pmc_ID.nunique()))
        tot_r += (sub.reuse_role == 'R').sum(); tot += len(sub)
    A('fig2_secondary_pooled', 'Fig. 2', 'Secondary share pooled over the four classes, %', round(100 * tot_r / tot, 2),
      'pooled papers.csv rows (= weighted mean of the four bars)')

    # Fig. 3/4: yearly secondary share per class (papers.csv rows, as plotted)
    p['year'] = pd.to_numeric(p['year'], errors='coerce')
    y = (p.dropna(subset=['class', 'year']).groupby(['class', 'year']).reuse_role
         .agg(n='size', n_R=lambda s: (s == 'R').sum()).reset_index())
    y['pct_R'] = 100 * y.n_R / y.n
    y['variant'] = name
    yearly_all.append(y)
    g = lambda c, yr: (y[(y['class'] == c) & (y.year == yr)].pct_R.round(1).tolist() or [np.nan])[0]
    for c, yrs in [('MGED', [2005, 2022, args.last_full_year]), ('RSGED', [2009, 2022, args.last_full_year]),
                   ('RSRA', [2009, 2022, args.last_full_year]), ('WGSRA', [2009, 2022, args.last_full_year])]:
        for yr in yrs:
            A(f'fig4_{c}_{yr}', 'Fig. 4', f'Secondary share {c} in {yr}, %', g(c, yr))
    w = y[(y['class'] == 'WGSRA') & y.year.between(2009, 2022)]
    A('fig4_WGSRA_range_2009_2022', 'Fig. 4', 'WGSRA secondary share range 2009-2022, %', f'{w.pct_R.min():.1f}-{w.pct_R.max():.1f}')
    mg = y[(y['class'] == 'MGED') & (y.pct_R > 50) & (y.year <= args.last_full_year)].sort_values('year')
    # first year from which secondary stays above 50% for MGED
    yrs = y[(y['class'] == 'MGED') & (y.year <= args.last_full_year)].sort_values('year')
    above = yrs.pct_R > 50
    first_stay = next((int(yr) for yr, ok in zip(yrs.year, above[::-1].cummin()[::-1]) if ok), None)
    A('fig4_MGED_secondary_majority_from', 'Fig. 4', 'MGED: secondary > 50% every year from', first_stay)
    for c in ['RSGED', 'RSRA']:
        yc = y[(y['class'] == c) & (y.year <= args.last_full_year)]
        A(f'fig4_{c}_last_primary_majority_year', 'Fig. 4', f'{c}: last year with primary majority',
          int(yc[yc.pct_R < 50].year.max()) if (yc.pct_R < 50).any() else None)
    ally = (p.dropna(subset=['class', 'year']).groupby('year').reuse_role.apply(lambda s: 100 * (s == 'R').mean()))
    win = ally[(ally.index >= 2004) & (ally.index <= args.last_full_year)]
    slope = np.polyfit(win.index, win.values, 1)[0]
    A('trend_secondary_pp_per_year', 'Abstract', f'Pooled secondary share, linear trend 2004-{args.last_full_year}, p.p./year', round(slope, 2),
      'OLS slope of the yearly pooled share (papers.csv rows); the manuscript says "10% per year"')
    A('trend_secondary_2004', 'Abstract', 'Pooled secondary share 2004, %', round(ally.get(2004, np.nan), 1))
    A(f'trend_secondary_{args.last_full_year}', 'Abstract', f'Pooled secondary share {args.last_full_year}, %',
      round(ally.get(args.last_full_year, np.nan), 1))

    # Fig. 5-8: datasets
    acc = m[['converted_accession', 'class', 'reuse_count', 'norm_reuse_count', 'time_public']].drop_duplicates('converted_accession')
    acc_c = acc.dropna(subset=['class'])
    A('datasets', 'Fig. 5', 'Datasets with a class (Fig. 5 n total)', len(acc_c))
    for c in CLS:
        s = acc_c[acc_c['class'] == c]
        r = s[s.reuse_count > 0]
        A(f'fig5_n_{c}', 'Fig. 5', f'Datasets, {c}', len(s))
        A(f'fig5_reused_{c}', 'Fig. 5', f'Datasets reused >= 1 time, {c}, %', round(100 * (s.reuse_count >= 1).mean(), 2),
          'reuse_count = distinct R articles per converted accession')
        A(f'fig5_not_reused_{c}', 'Fig. 5', f'Datasets never reused (RI = 0), {c}, %', round(100 * (s.reuse_count == 0).mean(), 2))
        A(f'fig6_mean_RI_reused_{c}', 'Fig. 6', f'Mean RI of reused datasets, {c}', round(r.reuse_count.mean(), 2),
          'as on Fig. 6 (datasets with RI > 0)')
        A(f'fig6_median_RI_reused_{c}', 'Fig. 6', f'Median RI of reused datasets, {c}', float(r.reuse_count.median()))
        A(f'mean_RI_all_{c}', 'Fig. 6', f'Mean RI over all datasets, {c}', round(s.reuse_count.mean(), 2))
        A(f'fig7_median_NRI_reused_{c}', 'Fig. 7', f'Median NRI of reused datasets, {c}', round(r.norm_reuse_count.median(), 3))
        A(f'fig7_mean_NRI_reused_{c}', 'Fig. 7', f'Mean NRI of reused datasets, {c}', round(r.norm_reuse_count.replace([np.inf, -np.inf], np.nan).mean(), 3), 'frozen run (column frozen): time_public to 2026-01-01, floor 1 day, inflated by new datasets; roles_v2 variants: time_public to 2026-11-19, floor 1 year')
    A('fig5_reused_pooled', 'Fig. 5', 'Datasets reused >= 1 time, all classes, %', round(100 * (acc_c.reuse_count >= 1).mean(), 2))
    A('datasets_RI_ge2_pct', 'Fig. 5', 'Datasets with RI >= 2, %', round(100 * (acc_c.reuse_count >= 2).mean(), 2))
    A('datasets_RI_ge10_pct', 'Fig. 5', 'Datasets with RI >= 10, %', round(100 * (acc_c.reuse_count >= 10).mean(), 2))
    A('datasets_RI_ge100', 'Fig. 17', 'Datasets with RI >= 100', int((acc_c.reuse_count >= 100).sum()))
    top = acc.sort_values('reuse_count', ascending=False).head(10)[['converted_accession', 'class', 'reuse_count']]
    top.to_csv(f'{args.out}/top10_datasets_{name}.csv', index=False)
    A('top10_datasets', 'Fig. 6 (old)', 'Top 10 datasets by RI', '; '.join(f'{a} ({c}, {r})' for a, c, r in top.itertuples(index=False)))
    A('top10_all_MGED', 'Fig. 6 (old)', 'All top 10 datasets are MGED', bool((top['class'] == 'MGED').all()))

df = pd.DataFrame(rows)
order = df.drop_duplicates('id')[['id', 'section', 'description', 'definition']]
wide = df.pivot_table(index='id', columns='variant', values='value', aggfunc='first')
out = order.merge(wide, left_on='id', right_index=True, how='left')
cols = ['id', 'section', 'description'] + [c for c in ['all'] + variants if c in out.columns] + ['definition']
out = out[cols]
out.to_csv(f'{args.out}/manuscript_numbers.csv', index=False)
pd.concat(yearly_all).to_csv(f'{args.out}/yearly_secondary_share.csv', index=False)


def cell(v):
    if isinstance(v, (int, np.integer, float)) and not isinstance(v, bool) and float(v).is_integer() \
            and not 1990 <= v <= 2100:
        return f'{int(v):,}'
    return '' if (v is None or (isinstance(v, float) and np.isnan(v))) else str(v)


md = ['# Numbers for the manuscript', '',
      'Generated by `scripts/manuscript_numbers.py` from the frozen run; one column per role variant. '
      'Edit the script, not this file.', '']
for sec, grp in out.groupby('section', sort=False):
    md += [f'## {sec}', '', '| ' + ' | '.join(cols) + ' |', '|' + '---|' * len(cols)]
    for _, r in grp.iterrows():
        md.append('| ' + ' | '.join(cell(r[c]).replace('|', '/') for c in cols) + ' |')
    md.append('')
open(f'{args.out}/manuscript_numbers.md', 'w').write('\n'.join(md) + '\n')
print(f'{len(out)} numbers -> {args.out}/manuscript_numbers.csv, .md')
