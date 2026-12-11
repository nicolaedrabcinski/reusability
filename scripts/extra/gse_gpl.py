"""GPL (platform) of each GEO series via NCBI E-utilities esummary (db=gds).
geo_samples.csv covers only part of GEO, so the platform is fetched per series.
Usage: gse_gpl.py MATRIX_OR_DATASETS_CSV OUT_CSV   (NCBI_API_KEY from the environment)"""
import os, sys, time, json, urllib.request, urllib.parse
import pandas as pd
src, out = sys.argv[1], sys.argv[2]
d = pd.read_csv(src, usecols=lambda c: c in ('accession', 'converted_accession', 'repository'))
if 'converted_accession' in d:  # matrix: use the canonical accession
    d = d.drop(columns='accession', errors='ignore').rename(columns={'converted_accession': 'accession'})
acc = d[d.repository == 'GEO'].accession.str.replace(r'^E-GEOD-', 'GSE', regex=True)
nums = sorted({int(a[3:]) for a in acc if a.startswith('GSE') and a[3:].isdigit()})
done = set(pd.read_csv(out).gse) if os.path.exists(out) else set()
todo = [n for n in nums if f'GSE{n}' not in done]
key = os.environ.get('NCBI_API_KEY', '')
url = 'https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esummary.fcgi'
first = not os.path.exists(out)
for i in range(0, len(todo), 400):
    ids = ','.join(str(200000000 + n) for n in todo[i:i + 400])
    data = urllib.parse.urlencode({'db': 'gds', 'id': ids, 'retmode': 'json', **({'api_key': key} if key else {})}).encode()
    for t in range(5):
        try:
            r = json.load(urllib.request.urlopen(url, data=data, timeout=120)); break
        except Exception as e:
            print('retry', e, flush=True); time.sleep(5 * (t + 1))
    else:
        continue
    res = r.get('result', {})
    rows = [{'gse': 'GSE' + str(int(u) - 200000000), 'gpl': ';'.join('GPL' + g for g in str(v.get('gpl', '')).split(';') if g),
             'n_samples': v.get('n_samples'), 'gdstype': v.get('gdstype')} for u, v in res.items() if u != 'uids']
    pd.DataFrame(rows).to_csv(out, mode='a', header=first, index=False); first = False
    print(i + 400, '/', len(todo), flush=True); time.sleep(0.15)
