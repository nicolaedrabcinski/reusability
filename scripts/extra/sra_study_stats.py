"""Per-study SRA stats from sra_complete_runs.csv: runs, biosamples, bases, consent (dbGaP).
Usage: sra_study_stats.py RUNS_CSV OUT_CSV"""
import sys, pandas as pd
src, out = sys.argv[1], sys.argv[2]
cols = ['Run', 'bases', 'SRAStudy', 'BioSample', 'Consent', 'dbgap_study_accession']
pairs, agg = [], []
for i, ch in enumerate(pd.read_csv(src, usecols=cols, dtype=str, chunksize=2_000_000)):
    ch = ch.dropna(subset=['SRAStudy'])
    ch['bases'] = pd.to_numeric(ch.bases, errors='coerce')
    ch['controlled'] = ch.Consent.fillna('public').ne('public')
    agg.append(ch.groupby('SRAStudy').agg(n_runs=('Run', 'size'), bases=('bases', 'sum'),
               n_controlled_runs=('controlled', 'sum'), dbgap=('dbgap_study_accession', 'first')))
    pairs.append(ch[['SRAStudy', 'BioSample']].drop_duplicates())
    print('chunk', i, flush=True)
a = pd.concat(agg).groupby(level=0).agg(n_runs=('n_runs', 'sum'), bases=('bases', 'sum'),
        n_controlled_runs=('n_controlled_runs', 'sum'), dbgap=('dbgap', 'first'))
b = pd.concat(pairs).drop_duplicates().groupby('SRAStudy').BioSample.nunique().rename('n_biosamples')
a.join(b).to_csv(out)
print('studies', len(a), 'controlled', (a.n_controlled_runs > 0).sum())
