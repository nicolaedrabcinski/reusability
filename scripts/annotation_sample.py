"""Stratified sample of article x dataset pairs for manual role annotation (point 3).

Strata: repository (GEO, SRA) x agreement between the date heuristic and the latent class role
  agree_G, agree_R      heuristic and LCA agree (confident, P <= 0.05 or >= 0.95)
  flip_to_G, flip_to_R  LCA reverses the heuristic
  uncertain             0.05 < P(generated) < 0.95
Equal numbers per stratum (disagreements are oversampled on purpose); stratum population sizes
are written to the key file, so accuracy can be re-weighted to the whole corpus (weight =
population / sampled).

Two files: annotate.csv (what the annotator sees: no labels, blind) and key.csv (labels and
weights, for scoring afterwards).
"""
import argparse

import numpy as np
import pandas as pd

ap = argparse.ArgumentParser()
ap.add_argument('--pairs', default='data/roles_v2/roles_v2_pairs.csv.gz')
ap.add_argument('--labels', default='data/reuse_check/all/labels_all.csv.gz')
ap.add_argument('--n', type=int, default=30, help='pairs per stratum (10 strata)')
ap.add_argument('--seed', type=int, default=20261208)
ap.add_argument('--out', default='data/roles_v2/annotation')
args = ap.parse_args()

import os
os.makedirs(args.out, exist_ok=True)
d = pd.read_csv(args.pairs, dtype={'pmc_ID': str, 'accession': str})
lab = pd.read_csv(args.labels, usecols=['pmc_ID', 'accession', 'evidence_quote', 'url'], dtype=str)
d = d.merge(lab, on=['pmc_ID', 'accession'], how='left')
p = d.p_generated
cat = np.select(
    [p.between(0.05, 0.95, inclusive='neither'),
     (d.role_heuristic == 'G') & (d.role_lca == 'G'), (d.role_heuristic == 'R') & (d.role_lca == 'R'),
     (d.role_heuristic == 'R') & (d.role_lca == 'G'), (d.role_heuristic == 'G') & (d.role_lca == 'R')],
    ['uncertain', 'agree_G', 'agree_R', 'flip_to_G', 'flip_to_R'], default='other')
d['agreement'] = cat
d['ann_stratum'] = d.repository + '|' + d.agreement
pop = d.ann_stratum.value_counts()
# one pair per article inside a stratum, so the annotator reads more different articles
samp = (d.sample(frac=1, random_state=args.seed).drop_duplicates(['ann_stratum', 'pmc_ID'])
        .groupby('ann_stratum', group_keys=False).head(args.n))
samp = samp.sample(frac=1, random_state=args.seed + 1).reset_index(drop=True)
samp['item'] = [f'A{i + 1:03d}' for i in range(len(samp))]
samp['population'] = samp.ann_stratum.map(pop)
samp['weight'] = samp.population / samp.ann_stratum.map(samp.ann_stratum.value_counts())

ann = samp[['item', 'pmc_ID', 'accession', 'repository', 'pmc_date', 'repository_date', 'url']].copy()
ann['geo_or_sra_url'] = np.where(ann.repository == 'GEO',
                                 'https://www.ncbi.nlm.nih.gov/geo/query/acc.cgi?acc=' + ann.accession,
                                 'https://www.ncbi.nlm.nih.gov/sra/?term=' + ann.accession)
for c in ['human_role', 'evidence_section', 'notes', 'annotator']:
    ann[c] = ''
ann.to_csv(f'{args.out}/annotate.csv', index=False)
samp[['item', 'pmc_ID', 'accession', 'repository', 'class', 'ann_stratum', 'population', 'weight',
      'role_heuristic', 'model_role', 'p_generated', 'role_lca', 'evidence_quote']].to_csv(f'{args.out}/key.csv', index=False)
guide = f"""# Manual annotation of generator / reuser roles

{len(samp)} pairs (article x dataset), {args.n} per stratum, strata = repository x agreement between the
date heuristic and the latent class model. The file is blind: no labels are shown.

For each row open the article (`url`) and the dataset page, find where the accession is mentioned
(Methods, Data availability, figure legends) and fill in:

- `human_role`: `generated` (this article produced and deposited the data), `reused` (it analyses
  data produced by others or by its own earlier study), `mentioned_only` (cites the accession without
  analysing it, e.g. in the Discussion), `unclear` (cannot decide from the text).
- `evidence_section`: where you decided (e.g. `Data availability`, `Methods 2.3`).
- `notes`: anything odd (wrong accession, superseries, same group re-analysing its own data).
- `annotator`: your initials. Two annotators on the same 60 items let us report agreement (kappa).

Rule of thumb: an article that deposits new data and also re-analyses its own older dataset is
`generated` for the new accession and `reused` for the old one.

Stratum sizes in the corpus (sampled {args.n} each):

```
{pop.to_string()}
```
Scoring: key.csv has the heuristic, model and LCA roles and a weight per item (population / sampled)
to re-weight accuracy back to all 591,294 pairs.
"""
open(f'{args.out}/README.md', 'w').write(guide)
print(guide)
print(samp.ann_stratum.value_counts().to_string())
