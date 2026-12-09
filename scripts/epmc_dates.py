"""Publication dates from Europe PMC for articles that have no accepted date.

parse_archive.py keeps only the <date date-type="accepted"> of each article (pre_filter_dates.csv);
~8% of the articles with accessions have none. For those, query the Europe PMC REST API by PMCID and
take firstPublicationDate, else electronicPublicationDate, else pubYear-01-01 (source is recorded).
create.ipynb uses the accepted date where it exists and this date otherwise.

Usage: python scripts/epmc_dates.py [--raw data/metadata_matrix_raw.csv] [--out data/epmc_dates_filled.csv]
Resumable: each batch of 100 PMCIDs is cached in data/epmc_dates_cache/.
"""
import argparse, json, os, time

import pandas as pd
import requests

ap = argparse.ArgumentParser()
ap.add_argument('--raw', default='data/metadata_matrix_raw.csv')
ap.add_argument('--dates', default='data/pre_filter_dates.csv')
ap.add_argument('--out', default='data/epmc_dates_filled.csv')
ap.add_argument('--cache', default='data/epmc_dates_cache')
ap.add_argument('--batch', type=int, default=100)
ap.add_argument('--workers', type=int, default=8)
args = ap.parse_args()

ids = pd.read_csv(args.raw, usecols=['pmc_ID'], dtype=str).pmc_ID.dropna().unique()
d = pd.read_csv(args.dates, dtype=str)
d['pmc_ID'] = d['File Name'].str.split('/').str[-1].str.split('.').str[0]
dt = pd.to_datetime(d['Date'], format='%Y/%m/%d', errors='coerce')
ok = d.loc[dt.notna() & (dt.dt.year >= 2000) & (dt <= pd.Timestamp.today()), 'pmc_ID']
todo = sorted(set(ids) - set(ok))
print(f'articles: {len(ids):,}; with a valid accepted date: {len(set(ids) & set(ok)):,}; to query: {len(todo):,}', flush=True)

os.makedirs(args.cache, exist_ok=True)
S = requests.Session()
S.headers['User-Agent'] = 'reusability-study/1.0'
URL = 'https://www.ebi.ac.uk/europepmc/webservices/rest/search'


def fetch(chunk):
    q = ' OR '.join(f'PMCID:{p}' for p in chunk)
    for k in range(6):
        try:
            r = S.get(URL, params={'query': q, 'resultType': 'core', 'format': 'json', 'pageSize': 1000}, timeout=120)
            if r.status_code == 200:
                return [{k2: x.get(k2) for k2 in ('pmcid', 'firstPublicationDate', 'electronicPublicationDate', 'pubYear')}
                        for x in r.json()['resultList']['result']]
            print('retry', r.status_code, flush=True)
        except (requests.RequestException, ValueError) as e:
            print('retry', type(e).__name__, flush=True)
        time.sleep(2 ** k)
    raise RuntimeError('Europe PMC request failed after retries')


from concurrent.futures import ThreadPoolExecutor


def batch(i):
    path = f'{args.cache}/{i:05d}.json'
    if not os.path.exists(path):
        res = fetch(todo[i * args.batch:(i + 1) * args.batch])
        json.dump(res, open(path + '.tmp', 'w'))
        os.replace(path + '.tmp', path)
    return path


nb = (len(todo) + args.batch - 1) // args.batch
recs = []
with ThreadPoolExecutor(args.workers) as ex:   # each request takes ~10 s at the server
    for k, path in enumerate(ex.map(batch, range(nb))):
        recs += json.load(open(path))
        if k % 50 == 0:
            print(f'batch {k} of {nb}', flush=True)

# Some records (e.g. NIH preprints in PMC) are found by a single PMCID query but not inside an OR
# query; ask for the ones the batches missed one by one.
found = {x.get('pmcid') for x in recs}
missed = [p for p in todo if p not in found]
print(f'not returned by batch queries: {len(missed):,}; querying them one by one', flush=True)
os.makedirs(f'{args.cache}/single', exist_ok=True)


def single(p):
    path = f'{args.cache}/single/{p}.json'
    if not os.path.exists(path):
        res = fetch([p])
        json.dump(res, open(path + '.tmp', 'w'))
        os.replace(path + '.tmp', path)
    return path


with ThreadPoolExecutor(args.workers) as ex:
    for k, path in enumerate(ex.map(single, missed)):
        recs += json.load(open(path))
        if k % 1000 == 0:
            print(f'single {k} of {len(missed)}', flush=True)

rows = {}
for x in recs:
    p = x.get('pmcid')
    if not p or p not in todo or p in rows:
        continue
    for src in ('firstPublicationDate', 'electronicPublicationDate'):
        if x.get(src):
            rows[p] = (x[src], src)
            break
    else:
        if x.get('pubYear'):
            rows[p] = (f"{x['pubYear']}-01-01", 'pubYear')
out = pd.DataFrame([(p, dte, s) for p, (dte, s) in rows.items()], columns=['pmc_ID', 'date', 'source'])
out['date'] = pd.to_datetime(out['date'], errors='coerce').dt.strftime('%Y/%m/%d')
out = out.dropna(subset=['date']).sort_values('pmc_ID')
out.to_csv(args.out, index=False)
print(f'dated: {len(out):,} of {len(todo):,}; by source: {out.source.value_counts().to_dict()}', flush=True)
