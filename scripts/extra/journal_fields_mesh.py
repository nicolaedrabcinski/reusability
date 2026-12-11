"""Fill fields for journals whose NLM Catalog record has no broad subject heading (mostly
journals started after ~2010) with the record's MeSH descriptors that are themselves broad
headings used by other journals. Rewrites the CSV in place; adds column 'heading_source'.
Usage: journal_fields_mesh.py journal_fields.csv"""
import os, sys, time, re, urllib.request, urllib.parse
import pandas as pd
p = sys.argv[1]
f = pd.read_csv(p, dtype=str).fillna('')
vocab = {h for s in f.broad_headings for h in s.split(';') if h}
if 'heading_source' not in f:
    f['heading_source'] = ''
f.loc[(f.heading_source == '') & (f.broad_headings != ''), 'heading_source'] = 'broad'
todo = f[(f.broad_headings == '') & (f.nlm_id != '')].nlm_id.str.replace(r'\.0$', '', regex=True).tolist()
key = os.environ.get('NCBI_API_KEY', '')
mesh = {}
for i in range(0, len(todo), 100):
    q = {'db': 'nlmcatalog', 'id': ','.join(todo[i:i + 100]), 'retmode': 'xml', **({'api_key': key} if key else {})}
    for t in range(5):
        try:
            x = urllib.request.urlopen('https://eutils.ncbi.nlm.nih.gov/entrez/eutils/efetch.fcgi',
                                       data=urllib.parse.urlencode(q).encode(), timeout=120).read().decode(); break
        except Exception as e:
            print('retry', e, flush=True); time.sleep(5 * (t + 1))
    else:
        continue
    for rec in x.split('<NLMCatalogRecord')[1:]:
        m = re.search(r'<NlmUniqueID>(\w+)</NlmUniqueID>', rec)
        if m:
            mesh[m.group(1)] = [d for d in re.findall(r'<DescriptorName[^>]*>([^<]+)<', rec) if d in vocab]
    print(i + 100, '/', len(todo), flush=True); time.sleep(0.5)
ids = f.nlm_id.str.replace(r'\.0$', '', regex=True)
fill = (f.broad_headings == '') & ids.map(lambda i: bool(mesh.get(i)))
f.loc[fill, 'broad_headings'] = ids[fill].map(lambda i: ';'.join(dict.fromkeys(mesh[i])))
f.loc[fill, 'heading_source'] = 'mesh'
f.to_csv(p, index=False)
print('filled from MeSH:', int(fill.sum()), 'still empty:', int((f.broad_headings == '').sum()))
