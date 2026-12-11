/*
 * Extra reuse analyses (--mode extra), run for each role variant in params.extra_variants (roles_v2/<variant>):
 *   1 factors       what predicts reuse (logistic + negative binomial on RI)
 *   2 citations     citations of the generator paper vs RI (needs params.citations_dir)
 *   3 time_to_reuse Kaplan-Meier time from release to first reuse
 *   4 self_reuse    reusing-paper authors vs dataset owners (G-paper authors + GEO people)
 *   5 access        controlled-access (dbGaP) SRA studies vs open
 *   6 journals      journals and NLM fields by share of secondary papers
 * Network inputs (NCBI) are kept in storeDir, so reruns only redo the analyses.
 * Results: params.outdir/extra/<variant>/
 */

process SRA_STUDY_STATS {
    storeDir "${params.outdir}/extra"
    input:  path runs
    output: path 'sra_study_stats.csv'
    script: "${params.python} ${projectDir}/scripts/extra/sra_study_stats.py ${runs} sra_study_stats.csv"
}

process GSE_GPL {
    // geo_samples.csv covers only part of GEO; the platform of each series comes from esummary (db=gds)
    storeDir "${params.outdir}/extra"
    input:  path matrix
    output: path 'gse_gpl.csv'
    script: "${params.python} ${projectDir}/scripts/extra/gse_gpl.py ${matrix} gse_gpl.csv"
}

process JOURNAL_FIELDS {
    storeDir "${params.outdir}/extra"
    input:  path matrix
    output: path 'journal_fields.csv'
    script: "${params.python} ${projectDir}/scripts/extra/journal_fields.py ${matrix} journal_fields.csv && ${params.python} ${projectDir}/scripts/extra/journal_fields_mesh.py journal_fields.csv"
}

process BUILD_TABLES {
    tag "$variant"
    publishDir "${params.outdir}/extra/${variant}", mode: 'copy'
    input:
    val variant
    path sra_stats
    path gse_gpl
    output:
    tuple val(variant), path('datasets.csv.gz')
    script:
    """
    ${params.python} ${projectDir}/scripts/extra/build_tables.py --variant ${variant} \\
        --roles-dir ${params.outdir}/roles_v2 --data ${params.outdir} \\
        --sra-stats ${sra_stats} --gse-gpl ${gse_gpl} --out .
    """
}

process EXTRA_ANALYSES {
    tag "$variant"
    publishDir "${params.outdir}/extra/${variant}", mode: 'copy'
    input:
    tuple val(variant), path(datasets)
    path fields
    output:
    path '*.{md,csv,csv.gz,png}'
    script:
    def P = "${params.python} ${projectDir}/scripts/extra"
    def R = "--roles-dir ${params.outdir}/roles_v2"
    def cit = file("${params.citations_dir}/openalex.csv").exists() ?
        "${P}/citations_reuse.py --variant ${variant} ${R} --datasets ${datasets} --cit ${params.citations_dir} --out ." : 'echo "no citations"'
    """
    ${P}/factors.py --datasets ${datasets} --out . --label ${variant}
    ${cit}
    ${P}/time_to_reuse.py --datasets ${datasets} --out . --label ${variant}
    ${P}/self_reuse.py --variant ${variant} ${R} --rc ${params.outdir}/reuse_check --out .
    ${P}/access.py --datasets ${datasets} --out . --label ${variant}
    ${P}/journals.py --variant ${variant} ${R} --fields ${fields} --out .
    """
}

workflow EXTRA {
    matrix = file("${params.outdir}/metadata_matrix_filtered.csv", checkIfExists: true)
    runs   = file("${params.outdir}/sra_complete_runs.csv", checkIfExists: true)
    tables = BUILD_TABLES(Channel.of(params.extra_variants.tokenize(',')).flatten(), SRA_STUDY_STATS(runs), GSE_GPL(matrix))
    EXTRA_ANALYSES(tables, JOURNAL_FIELDS(matrix))
}
