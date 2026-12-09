"""Broad subject headings of each journal from the NLM Catalog (E-utilities).
Usage: journal_fields.py MATRIX_CSV OUT_CSV   (appends; resumes from OUT_CSV)"""
import os, sys, time, json, urllib.request, urllib.parse
import pandas as pd
src, out = sys.argv[1], sys.argv[2]
key = os.environ.get('NCBI_API_KEY', '')
E = 'https://eutils.ncbi.nlm.nih.gov/entrez/eutils/'
def get(ep, **p):
    if key: p['api_key'] = key
    for t in range(5):
        try:
            return json.load(urllib.request.urlopen(E + ep + '?' + urllib.parse.urlencode(p), timeout=60))
        except Exception as e:
            print('retry', e, flush=True); time.sleep(3 * (t + 1))
    return {}
js = pd.read_csv(src, usecols=['journal']).journal.dropna().value_counts()
done = set(pd.read_csv(out).journal) if os.path.exists(out) else set()
first = not os.path.exists(out)
for i, j in enumerate(js.index):
    if j in done: continue
    r = get('esearch.fcgi', db='nlmcatalog', term=f'"{j}"[ta] AND ncbijournals[sb]', retmode='json')
    ids = r.get('esearchresult', {}).get('idlist', [])[:1]
    heads, title = '', ''
    if ids:
        s = get('esummary.fcgi', db='nlmcatalog', id=ids[0], retmode='json').get('result', {}).get(ids[0], {})
        heads = ';'.join(s.get('broadheading', []) or []); title = s.get('titlemainlist', [{}])[0].get('title', '') if s.get('titlemainlist') else ''
    pd.DataFrame([{'journal': j, 'nlm_id': ids[0] if ids else '', 'broad_headings': heads, 'title': title}]).to_csv(out, mode='a', header=first, index=False)
    first = False
    if i % 100 == 0: print(i, '/', len(js), flush=True)
    time.sleep(0.12 if key else 0.35)
