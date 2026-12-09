"""Dataset-level table for the extra reuse analyses.
One row per dataset (converted accession): class, release date, RI, first reuse date,
sample count, species group, platform, platform family, data volume, access (dbGaP consent).
Usage: build_tables.py --variant lca|heuristic [--roles-dir data/roles_v2] [--data data]
                       --sra-stats sra_study_stats.csv --out DIR"""
import argparse, os, re
import numpy as np, pandas as pd

ap = argparse.ArgumentParser()
ap.add_argument('--variant', default='lca')
ap.add_argument('--roles-dir', default='data/roles_v2')
ap.add_argument('--data', default='data')
ap.add_argument('--sra-stats', required=True)
ap.add_argument('--gse-gpl', help='gse_gpl.csv from gse_gpl.py (platform per series from NCBI)')
ap.add_argument('--out', required=True)
a = ap.parse_args()
os.makedirs(a.out, exist_ok=True)
REF = pd.Timestamp('2026-11-19')  # last article date of the corpus

m = pd.read_csv(f'{a.roles_dir}/{a.variant}/metadata_matrix_filtered.csv', low_memory=False)
m['pmc_date'] = pd.to_datetime(m.pmc_date, errors='coerce')
m['repository_date'] = pd.to_datetime(m.repository_date, errors='coerce')
R = m[m.reuse_role == 'R']
g = m.groupby('converted_accession')
ds = g.agg(repository=('repository', 'first'), cls=('class', 'first'), release=('repository_date', 'min'),
           species=('species', 'first'), hardware=('hardware', 'first'),
           library_strategy=('library_strategy', 'first'), sra_bases_matrix=('sraBases', 'first'),
           sra_access=('sraAccess', 'first'), n_papers=('pmc_ID', 'nunique'))
rg = R.groupby('converted_accession')
ds['RI'] = rg.pmc_ID.nunique().reindex(ds.index).fillna(0).astype(int)
ds['first_reuse'] = rg.pmc_date.min().reindex(ds.index)
ds['n_reuse_nodate'] = R[R.pmc_date.isna()].groupby('converted_accession').pmc_ID.nunique().reindex(ds.index).fillna(0).astype(int)
ds['n_gen'] = m[m.reuse_role == 'G'].groupby('converted_accession').pmc_ID.nunique().reindex(ds.index).fillna(0).astype(int)
ds['years_public'] = ((REF - ds.release).dt.days / 365.25).clip(lower=1)
ds['NRI'] = ds.RI / ds.years_public
ds['release_year'] = ds.release.dt.year

# GEO: sample count, taxonomy, main platform (most frequent GPL among the series' samples)
gse = pd.Series(ds.index, index=ds.index).str.replace(r'^E-GEOD-', 'GSE', regex=True)
gs = pd.read_csv(f'{a.data}/geo_series.csv', usecols=['Accession', 'Taxonomy', 'Sample Count'])
gs = gs.drop_duplicates('Accession').set_index('Accession')
smp = pd.read_csv(f'{a.data}/geo_samples.csv', usecols=['Platform', 'Series'], dtype=str).dropna()
smp['Platform'] = smp.Platform.str.split(',').str[0]
smp['Series'] = smp.Series.str.split(',')
smp = smp.explode('Series')
top = smp.groupby(['Series', 'Platform']).size().rename('n').reset_index()
top = top.sort_values('n').drop_duplicates('Series', keep='last').set_index('Series').Platform
gp = pd.read_csv(f'{a.data}/geo_platforms.csv', usecols=['Accession', 'Title']).drop_duplicates('Accession').set_index('Accession').Title
geo = ds.repository.eq('GEO')
ds['gpl'] = np.where(geo, gse.map(top), None)
if a.gse_gpl:
    eg = pd.read_csv(a.gse_gpl).drop_duplicates('gse').set_index('gse').gpl.str.split(';').str[0]
    ds['gpl'] = np.where(geo, gse.map(eg).fillna(pd.Series(ds.gpl, index=ds.index)), None)
ds['gpl_title'] = ds.gpl.map(gp)
ds['geo_samples'] = np.where(geo, pd.to_numeric(gse.map(gs['Sample Count']), errors='coerce'), np.nan)
ds['geo_taxonomy'] = np.where(geo, gse.map(gs['Taxonomy']), None)

# SRA: runs, biosamples, bases, controlled access
st = pd.read_csv(a.sra_stats, index_col=0)
sra = ds.repository.eq('SRA')
for c in ('n_runs', 'n_biosamples', 'bases', 'n_controlled_runs'):
    ds['sra_' + c] = np.where(sra, ds.index.map(st[c]), np.nan)
ds['sra_dbgap'] = np.where(sra, ds.index.map(st['dbgap']), None)
ds['controlled'] = np.where(sra, (ds.sra_n_controlled_runs > 0) | ~ds.sra_access.fillna('public').isin(['public']), np.nan)

ds['n_samples'] = ds.geo_samples.fillna(ds.sra_n_biosamples)

def species_group(s):
    if not isinstance(s, str) or not s:
        return 'unknown'
    if ';' in s:
        return 'multiple'
    t = s.lower()
    if 'metagenome' in t:
        return 'metagenome'
    return {'homo sapiens': 'human', 'mus musculus': 'mouse', 'rattus norvegicus': 'rat'}.get(t,
           'model organism' if re.match(r'(arabidopsis thaliana|drosophila melanogaster|caenorhabditis elegans|danio rerio|saccharomyces cerevisiae|escherichia coli)', t) else 'other')
ds['species_raw'] = ds.geo_taxonomy.where(geo, ds.species)
ds['species_group'] = ds.species_raw.map(species_group)

PLAT = [('Affymetrix', r'affymetrix|\[.*\]|genechip'), ('Agilent', r'agilent'), ('Illumina', r'illumina|infinium|beadchip|hiseq|nextseq|novaseq|miseq|genome analyzer'),
        ('Ion Torrent', r'ion torrent|ion s5|ion proton|ion pgm'), ('PacBio', r'pacbio|revio|sequel|pacific bio'),
        ('Nanopore', r'nanopore|minion|gridion|promethion'), ('BGI/MGI', r'bgiseq|dnbseq|mgiseq|bgi|mgi'),
        ('454/SOLiD', r'454|solid|ab \d'), ('NimbleGen', r'nimblegen')]
def plat_family(s):
    if not isinstance(s, str):
        return 'unknown'
    t = s.lower()
    for name, rx in PLAT:
        if re.search(rx, t):
            return name
    return 'other'
ds['platform_raw'] = ds.gpl_title.where(geo & ds.gpl_title.notna(), ds.hardware)
ds['platform'] = ds.platform_raw.map(plat_family)
ds.index.name = 'accession'
ds.to_csv(f'{a.out}/datasets.csv.gz')
print(ds.shape)
print(ds.groupby('cls')[['n_samples', 'release_year']].apply(lambda d: d.notna().mean()))
print(ds.species_group.value_counts()); print(ds.platform.value_counts())
print('controlled SRA datasets', (ds.controlled == 1).sum(), 'of', sra.sum())
