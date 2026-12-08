"""Recompute generator/reuser (primary/secondary) roles with the text check and the latent class model.

Reads the frozen filtered matrix (one row per article x dataset pair) and writes, for each role
variant, a copy of metadata_matrix_filtered.csv and papers.csv with the same columns, so that
visualize.ipynb and manuscript_numbers.py run on it unchanged. Nothing in data/ is overwritten.

Variants
  heuristic          roles as in the frozen run (date heuristic, +/-270 days); a copy for reference
  lca                G if the latent class posterior P(generated) >= 0.5, else R   (main variant)
  model              the text-check model role where it decided (generated -> G, reused or
                     mentioned_only -> R), the date heuristic where it did not
  lca_no_mentioned   as lca, but pairs the model calls mentioned_only and lca calls R are dropped
                     (the paper only mentions the dataset, it does not analyse it)

reuse_count (RI) = number of distinct R articles per converted accession; recomputed for every variant.
time_public = (reference date - release date) / 365, floored at --min-years (default: last article date
2026-11-19 and 1 year, as decided 08.12; the frozen run used 2026-01-01 and 1 day);
norm_reuse_count (NRI) = reuse_count / time_public.
"""
import argparse
import os

import pandas as pd

ap = argparse.ArgumentParser()
ap.add_argument('--matrix', default='data/metadata_matrix_filtered.csv')
ap.add_argument('--lca', default='data/reuse_check/lca_full/lca_pairs.csv.gz')
ap.add_argument('--labels', default='data/reuse_check/all/labels_all.csv.gz')
ap.add_argument('--out', default='data/roles_v2')
ap.add_argument('--threshold', type=float, default=0.5)
ap.add_argument('--ref-date', default='2026-11-19', help='reference date for time_public')
ap.add_argument('--min-years', type=float, default=1.0, help='floor of time_public in years')
args = ap.parse_args()

m = pd.read_csv(args.matrix, low_memory=False)
n0 = len(m)
rel = pd.to_datetime(m.repository_date, format='mixed', errors='coerce')
m['time_public'] = ((pd.Timestamp(args.ref_date) - rel).dt.days / 365).clip(lower=args.min_years)
key = ['pmc_ID', 'accession']
lca = pd.read_csv(args.lca, usecols=key + ['p_generated', 's_heuristic', 's_repo_link', 's_authors', 's_llm'],
                  dtype={'pmc_ID': str, 'accession': str})
lab = pd.read_csv(args.labels, usecols=key + ['role', 'confidence', 'stratum'], dtype={'pmc_ID': str, 'accession': str})
lab = lab.rename(columns={'role': 'model_role', 'confidence': 'model_confidence'})
m = m.merge(lca, on=key, how='left', validate='one_to_one').merge(lab, on=key, how='left', validate='one_to_one')
assert len(m) == n0, 'join changed the number of pairs'
miss_lca = m.p_generated.isna().sum()
miss_lab = m.model_role.isna().sum()

m['role_heuristic'] = m['reuse_role']
m['role_lca'] = (m.p_generated >= args.threshold).map({True: 'G', False: 'R'}).where(m.p_generated.notna(), m.reuse_role)
mod = m.model_role.map({'generated': 'G', 'reused': 'R', 'mentioned_only': 'R'})
m['role_model'] = mod.fillna(m.reuse_role)

os.makedirs(args.out, exist_ok=True)
pair_cols = ['pmc_ID', 'accession', 'converted_accession', 'repository', 'class', 'stratum', 'pmc_date',
             'repository_date', 's_heuristic', 's_repo_link', 's_authors', 's_llm', 'model_role',
             'model_confidence', 'p_generated', 'role_heuristic', 'role_lca', 'role_model']
m[pair_cols].to_csv(f'{args.out}/roles_v2_pairs.csv.gz', index=False)

base_cols = [c for c in pd.read_csv(args.matrix, nrows=0).columns]


def write_variant(name, df, role_col):
    d = df.copy()
    d['reuse_role'] = d[role_col]
    rc = d[d.reuse_role == 'R'].groupby('converted_accession')['pmc_ID'].nunique()
    d['reuse_count'] = d.converted_accession.map(rc).fillna(0).astype(int)
    d['norm_reuse_count'] = d['reuse_count'] / d['time_public']
    os.makedirs(f'{args.out}/{name}', exist_ok=True)
    d[base_cols].to_csv(f'{args.out}/{name}/metadata_matrix_filtered.csv', index=False)
    p = d[['pmc_ID', 'repository', 'reuse_role', 'pmc_date', 'library_strategy', 'class']].copy()
    p['pmc_date'] = pd.to_datetime(p['pmc_date'], errors='coerce')
    p['year'] = p['pmc_date'].dt.year
    p = p.drop_duplicates(subset=['pmc_ID', 'repository', 'reuse_role', 'class'])
    p.to_csv(f'{args.out}/{name}/papers.csv', index=False)
    return d


write_variant('heuristic', m, 'role_heuristic')
write_variant('lca', m, 'role_lca')
write_variant('model', m, 'role_model')
drop = (m.model_role == 'mentioned_only') & (m.role_lca == 'R')
write_variant('lca_no_mentioned', m[~drop], 'role_lca')

# summary
L = ['# Roles v2: date heuristic vs text check vs latent class', '',
     f'Pairs: {n0:,}; without an LCA posterior: {miss_lca:,} (kept heuristic role); '
     f'without a model label: {miss_lab:,}. Threshold P(generated) >= {args.threshold}.', '']
for col in ['role_lca', 'role_model']:
    L += [f'## heuristic vs {col}', '', '```', pd.crosstab(m.role_heuristic, m[col], margins=True).to_string(), '```', '']
L += ['## Flips by class (heuristic -> lca)', '', '```',
      pd.crosstab(m['class'].fillna('NA'), m.role_heuristic + '->' + m.role_lca, margins=True).to_string(), '```', '']
L += [f'Pairs dropped in lca_no_mentioned (model: mentioned_only, lca: R): {drop.sum():,}', '']
unc = m.p_generated.between(0.05, 0.95, inclusive='neither')
L += [f'Uncertain pairs (0.05 < P < 0.95): {unc.sum():,} ({unc.mean():.1%}); by repository: '
      + ', '.join(f'{k} {v:,}' for k, v in m[unc].repository.value_counts().items()), '']
neg = (pd.to_datetime(m.pmc_date, errors='coerce') - pd.to_datetime(m.repository_date, format='mixed', errors='coerce')).dt.days
L += [f'Pairs that lca makes R although the article predates the dataset release (pub_delay < 0): '
      f'{((m.role_lca == "R") & (neg < 0)).sum():,}; heuristic G -> lca R with pub_delay < 0: '
      f'{((m.role_heuristic == "G") & (m.role_lca == "R") & (neg < 0)).sum():,}', '']
open(f'{args.out}/roles_v2_summary.md', 'w').write('\n'.join(L) + '\n')
print('\n'.join(L))
