"""Spot-check accession -> article counts of the frozen run against Europe PMC search.

For a stratified sample of accessions (GEO by number of citing articles, plus SRA) compares
  ours_regex    distinct articles whose text matched the accession (data/pre_filter_matrix.csv)
  ours_filtered distinct articles for that accession after filters (metadata_matrix_filtered.csv)
  epmc_text     Europe PMC hitCount for "<acc>" AND OPEN_ACCESS:y, published up to the snapshot date
  epmc_annot    Europe PMC hitCount for ACCESSION_ID:<acc> AND OPEN_ACCESS:y (text-mined accessions)
Europe PMC keeps adding articles and searches reference lists and supplementary text as well, so
an exact match is not expected; the point is to catch gross losses or inflation.
"""
import argparse
import json
import time
import urllib.parse
import urllib.request

import pandas as pd

ap = argparse.ArgumentParser()
ap.add_argument('--prefilter', default='data/pre_filter_matrix.csv')
ap.add_argument('--matrix', default='data/metadata_matrix_filtered.csv')
ap.add_argument('--snapshot', default='2026-11-19')
ap.add_argument('--per-stratum', type=int, default=8)
ap.add_argument('--seed', type=int, default=20261208)
ap.add_argument('--out', default='data/manuscript_numbers/europepmc_spotcheck.csv')
args = ap.parse_args()

pf = pd.read_csv(args.prefilter, usecols=['pmc_id', 'accession'])
ours_regex = pf.drop_duplicates().groupby('accession').pmc_id.nunique()
m = pd.read_csv(args.matrix, usecols=['pmc_ID', 'accession', 'repository'], low_memory=False)
ours_f = m.groupby('accession').pmc_ID.nunique()
repo = m.drop_duplicates('accession').set_index('accession').repository

df = pd.DataFrame({'ours_filtered': ours_f, 'repository': repo})
df['ours_regex'] = ours_regex.reindex(df.index).fillna(0).astype(int)
geo = df[(df.repository == 'GEO') & df.index.str.startswith('GSE')]
sra = df[df.repository == 'SRA']
strata = {
    'GEO top (>=500)': geo[geo.ours_filtered >= 500],
    'GEO 50-499': geo[geo.ours_filtered.between(50, 499)],
    'GEO 5-49': geo[geo.ours_filtered.between(5, 49)],
    'GEO 2-4': geo[geo.ours_filtered.between(2, 4)],
    'GEO 1': geo[geo.ours_filtered == 1],
    'SRA >=5': sra[sra.ours_filtered >= 5],
    'SRA 1-4': sra[sra.ours_filtered.between(1, 4)],
}
rows = []
for name, s in strata.items():
    take = s.sample(min(args.per_stratum, len(s)), random_state=args.seed)
    for acc, r in take.iterrows():
        rows.append(dict(stratum=name, accession=acc, repository=r.repository,
                         ours_regex=int(r.ours_regex), ours_filtered=int(r.ours_filtered)))


def hits(q):
    url = ('https://www.ebi.ac.uk/europepmc/webservices/rest/search?' +
           urllib.parse.urlencode({'query': q, 'format': 'json', 'pageSize': 1, 'resultType': 'idlist'}))
    for attempt in range(4):
        try:
            with urllib.request.urlopen(url, timeout=60) as fh:
                return int(json.load(fh)['hitCount'])
        except Exception:
            time.sleep(2 ** attempt)
    return None


date = f'FIRST_PDATE:[1900-01-01 TO {args.snapshot}]'
for r in rows:
    a = r['accession']
    r['epmc_text'] = hits(f'"{a}" AND OPEN_ACCESS:y AND IN_EPMC:y AND {date}')
    r['epmc_annot'] = hits(f'ACCESSION_ID:{a} AND OPEN_ACCESS:y AND {date}')
    time.sleep(0.3)
out = pd.DataFrame(rows)
out['ratio_regex_to_epmc_text'] = (out.ours_regex / out.epmc_text.replace(0, pd.NA)).round(2)
out.to_csv(args.out, index=False)
print(out.to_string(index=False))
ok = out.dropna(subset=['epmc_text'])
print('\nmedian ours_regex / epmc_text by stratum:')
print(ok.groupby('stratum', sort=False).ratio_regex_to_epmc_text.median().to_string())
