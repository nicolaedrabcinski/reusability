"""Export the publication x dataset table to static JSON files for the reuse website.

Usage (from the repo root on the server):
    .venv/bin/python scripts/export_site_data.py --variant heuristic --out site/data

--variant picks the role source: data/roles_v2/<variant>/metadata_matrix_filtered.csv
(heuristic, lca, model, lca_no_mentioned). RI and NRI are taken from that file
(RI = distinct R articles per converted accession, NRI = RI / max(years public, 1)).

Output
  meta.json              build info, role source, reference date, totals per class
  shards/XX.json         datasets keyed by accession; XX = FNV-1a(accession) % 256 in hex.
                         Alias accessions (PRJNA/SRR/... mentioned in papers) map to the
                         canonical one as {"=": "SRP..."}
  top/<CLASS>.json       top datasets per class by RI and by NRI
  stats.json             per-class yearly counts and RI distribution
  pairs.csv.gz           full publication x dataset table (download)
"""
import argparse
import datetime as dt
import gzip
import json
import os

import pandas as pd

CLASSES = ['MGED', 'RSGED', 'RSRA', 'WGSRA']
NSHARD = 256


def fnv1a(s):
    h = 0x811C9DC5
    for b in s.encode():
        h ^= b
        h = (h * 0x01000193) & 0xFFFFFFFF
    return h


def shard_of(acc):
    return f'{fnv1a(acc.upper()) % NSHARD:02x}'


def num(v, k):
    return None if pd.isna(v) else round(float(v), k)


def clean(v):
    return None if pd.isna(v) else v


ap = argparse.ArgumentParser()
ap.add_argument('--variant', default='heuristic')
ap.add_argument('--roles-dir', default='data/roles_v2')
ap.add_argument('--out', default='site/data')
ap.add_argument('--ref-date', default='2026-11-19')
ap.add_argument('--top', type=int, default=500)
ap.add_argument('--evidence', default=None,
                help='card_pairs.csv.gz with role_source and card_reason per pair (optional)')
args = ap.parse_args()

src = f'{args.roles_dir}/{args.variant}/metadata_matrix_filtered.csv'
cols = ['journal', 'pmc_ID', 'accession', 'converted_accession', 'repository', 'repository_date',
        'species', 'library_strategy', 'time_public', 'reuse_count', 'norm_reuse_count', 'pmc_date',
        'reuse_role', 'class']
m = pd.read_csv(src, usecols=cols, low_memory=False, dtype={'pmc_ID': str})
m['pmc_date'] = pd.to_datetime(m.pmc_date, format='mixed', errors='coerce').dt.strftime('%Y-%m-%d')
m['repository_date'] = pd.to_datetime(m.repository_date, format='mixed', errors='coerce').dt.strftime('%Y-%m-%d')
reasons = []
if args.evidence:
    ev = pd.read_csv(args.evidence, usecols=['pmc_ID', 'accession', 'role_source', 'card_reason'], dtype={'pmc_ID': str})
    m = m.merge(ev, on=['pmc_ID', 'accession'], how='left', validate='many_to_one')
    reasons = sorted(m.card_reason.dropna().unique())
    m['reason_i'] = m.card_reason.map({r: i for i, r in enumerate(reasons)})
os.makedirs(f'{args.out}/shards', exist_ok=True)
os.makedirs(f'{args.out}/top', exist_ok=True)

# one row per dataset
acc = (m.sort_values('pmc_date')
       .groupby('converted_accession', sort=False)
       .agg(cls=('class', 'first'), repo=('repository', 'first'), rel=('repository_date', 'first'),
            sp=('species', 'first'), ls=('library_strategy', 'first'), ri=('reuse_count', 'first'),
            nri=('norm_reuse_count', 'first'), yrs=('time_public', 'first')))
check = m[m.reuse_role == 'R'].groupby('converted_accession').pmc_ID.nunique().reindex(acc.index, fill_value=0)
assert (check == acc.ri).all(), 'RI in the matrix does not match distinct R articles'

shards = {f'{i:02x}': {} for i in range(NSHARD)}
papers = m.sort_values(['converted_accession', 'reuse_role', 'pmc_date'])
for a, g in papers.groupby('converted_accession', sort=False):
    r = acc.loc[a]
    rec = {'c': clean(r.cls), 'r': r.repo, 'd': clean(r.rel), 's': clean(r.sp), 'l': clean(r.ls),
           'ri': int(r.ri), 'nri': num(r.nri, 3), 'y': num(r.yrs, 2),
           'p': [[p, clean(j), clean(d), role] for p, j, d, role in
                 zip(g.pmc_ID, g.journal, g.pmc_date, g.reuse_role)]}
    if reasons:
        for row, src, ri in zip(rec['p'], g.role_source, g.reason_i):
            row += [clean(src), None if pd.isna(ri) else int(ri)]
    al = sorted(set(g.accession) - {a})
    if al:
        rec['a'] = al
    shards[shard_of(a)][a] = rec
aliases = m.loc[m.accession != m.converted_accession, ['accession', 'converted_accession']].drop_duplicates()
for al, a in zip(aliases.accession, aliases.converted_accession):
    s = shards[shard_of(al)]
    if al in s and '=' not in s[al]:
        continue  # a canonical accession wins over an alias
    if al in s:
        s[al]['='] = sorted(set(s[al]['='] if isinstance(s[al]['='], list) else [s[al]['=']]) | {a})
    else:
        s[al] = {'=': a}
for k, v in shards.items():
    with open(f'{args.out}/shards/{k}.json', 'w') as f:
        json.dump(v, f, separators=(',', ':'), allow_nan=False)

# top lists
for c in CLASSES:
    s = acc[acc.cls == c]
    out = {}
    for key in ['ri', 'nri']:
        t = s.sort_values([key, 'ri'], ascending=False).head(args.top)
        out[key] = [[a, clean(r.rel), clean(r.sp), int(r.ri), num(r.nri, 3)] for a, r in t.iterrows()]
    with open(f'{args.out}/top/{c}.json', 'w') as f:
        json.dump(out, f, separators=(',', ':'), allow_nan=False)

# stats
acc['rel_year'] = pd.to_datetime(acc.rel, errors='coerce').dt.year
m['pmc_year'] = pd.to_datetime(m.pmc_date, errors='coerce').dt.year
bins = [-1, 0, 1, 5, 10, 50, 100, 10 ** 9]
labels = ['0', '1', '2-5', '6-10', '11-50', '51-100', '>100']
stats = {}
for c in CLASSES:
    s = acc[acc.cls == c]
    mc = m[m['class'] == c]
    years = sorted(set(s.rel_year.dropna().astype(int)) | set(mc.pmc_year.dropna().astype(int)))
    stats[c] = {
        'datasets': int(len(s)),
        'reused': int((s.ri > 0).sum()),
        'pairs': int(len(mc)),
        'papers': int(mc.pmc_ID.nunique()),
        'ri_mean_reused': round(float(s[s.ri > 0].ri.mean()), 2),
        'ri_median_reused': float(s[s.ri > 0].ri.median()),
        'ri_hist': {'labels': labels,
                    'counts': pd.cut(s.ri, bins=bins, labels=labels).value_counts().reindex(labels).astype(int).tolist()},
        'years': years,
        'released': [int((s.rel_year == y).sum()) for y in years],
        'gen_papers': [int(mc[(mc.pmc_year == y) & (mc.reuse_role == 'G')].pmc_ID.nunique()) for y in years],
        'reuse_papers': [int(mc[(mc.pmc_year == y) & (mc.reuse_role == 'R')].pmc_ID.nunique()) for y in years],
    }
with open(f'{args.out}/stats.json', 'w') as f:
    json.dump(stats, f, separators=(',', ':'), allow_nan=False)

meta = {'variant': args.variant, 'ref_date': args.ref_date, 'built': dt.date.today().isoformat(),
        'pairs': int(len(m)), 'datasets': int(len(acc)), 'papers': int(m.pmc_ID.nunique()),
        'journals': int(m.journal.nunique()), 'nshard': NSHARD, 'reasons': reasons}
with open(f'{args.out}/meta.json', 'w') as f:
    json.dump(meta, f, indent=1)

out_cols = ['pmc_ID', 'journal', 'pmc_date', 'accession', 'converted_accession', 'repository', 'class',
            'repository_date', 'species', 'library_strategy', 'reuse_role', 'reuse_count', 'norm_reuse_count']
with gzip.open(f'{args.out}/pairs.csv.gz', 'wt') as f:
    m[out_cols].to_csv(f, index=False)
print(json.dumps(meta))
