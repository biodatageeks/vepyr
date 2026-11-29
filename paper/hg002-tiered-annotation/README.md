# HG002 trio: three tiers of annotation

The analysis behind Figure 1B and Supplementary Section 4.7 of the vepyr paper:
the GIAB HG002 genome (NIST v4.2.1, chromosomes 1-22, 4,096,123 variants after
splitting) is annotated with vepyr and analysed together with data of both
parents and other sources read from their URLs, in one Python session.

| Tier | Source | Mechanism |
|---|---|---|
| 1 core cache | Ensembl 116 `ensembl` vepyr cache | `vepyr.annotate()` |
| 2 plugin caches | ClinVar (weekly release 2026-07-06), AlphaMissense, SpliceAI, CADD v1.7 | `vepyr.annotate(plugins=...)` |
| 3 ad hoc | GIAB v3.6 stratifications, v4.2.1 benchmark regions and VCFs of HG002's parents, gnomAD v4.1 constraint, ClinGen gene-disease validity, Ensembl 116 GFF3 (12 files) | read from the URL on every run (polars-bio, Polars) |

## Reproduce

```bash
python -m venv hg002 && . hg002/bin/activate
pip install "vepyr[polars-bio]==0.11.0" "polars-bio==0.38.0" scipy matplotlib
export HG002_DATA=/path/to/data      # required; layout below
python analysis.py all               # tiers 1-3 in one Python session -> results/
python figures.py                    # results/ -> figures/figS_*.pdf
```

vepyr installs pyarrow and Polars itself. `python analysis.py annotate` and
`python analysis.py analyze` run the two stages separately. `HG002_CACHE`,
`HG002_ANNOTATED` and `HG002_RESULTS` override the core cache, the annotated
Parquet file and the results directory; `analyze` with `HG002_ANNOTATED` set
does not need `HG002_DATA`. `python figures.py <dir>` draws the figures of
another results directory into `<dir>/figures/`.

Inputs under `$HG002_DATA`:

- `hg002/HG002_v4.2.1.split.vcf.gz` (+ `.tbi`): the GIAB v4.2.1 benchmark VCF,
  chromosomes 1-22, multiallelic records split;
- `vepyr_cache/116_GRCh38_ensembl`: the core cache, chromosomes 1-22 (30 GiB),
  from `vepyr.download_cache(116, "vepyr_cache", cache_type="ensembl",
  chroms=[str(c) for c in range(1, 23)])`. vepyr 0.11.0 needs a cache with the
  `gene_start` and `gene_end` transcript columns, so a cache built or downloaded
  with vepyr 0.10.0 or earlier does not work;
- `vepyr_plugin_cache/plugin/{clinvar,alphamissense,spliceai,cadd}`: plugin
  caches, chromosomes 1-22 (90 GiB), built with `vepyr.build_plugin_cache()`
  from the vepyr-plugins manifests v0.1.1 (commit 3e1c039) or downloaded with
  `vepyr.download_plugin_cache()`;
- `Homo_sapiens.GRCh38.dna.primary_assembly.fa` (+ `.fai`): the Ensembl
  GRCh38 reference.

Tier-3 sources are never stored. `results/sources.json` records what was read,
from where, how many rows and how long each read took. The parental VCFs are
read from the public `s3://giab` bucket without credentials, because polars-bio
reads VCF from object stores but not over HTTPS; a network that blocks S3 stops
these two reads. The ClinGen file changes daily, so the ClinGen counts depend on
the day of the run.

## Smoke mode

`HG002_CHROMS` restricts the run to some autosomes, so the code can be checked
without the 120 GiB of caches. On chromosome 22 the caches take 1.8 GB and the
whole session takes about a minute, most of it reading the tier-3 files, which
are still read in full:

```bash
export HG002_DATA=/path/to/smoke HG002_CHROMS=22
python -c "
import vepyr
vepyr.download_cache(116, '$HG002_DATA/vepyr_cache', cache_type='ensembl', chroms=['22'])
for p in ('clinvar', 'alphamissense', 'spliceai', 'cadd'):
    vepyr.download_plugin_cache(p, 116, '$HG002_DATA/vepyr_plugin_cache', chroms=['22'])
"
mkdir -p $HG002_DATA/hg002
bcftools view -r chr22 -Oz -o $HG002_DATA/hg002/HG002_v4.2.1.split.vcf.gz \
    /path/to/HG002_v4.2.1.split.vcf.gz
tabix -p vcf $HG002_DATA/hg002/HG002_v4.2.1.split.vcf.gz
# plus the GRCh38 FASTA (+ .fai) in $HG002_DATA, as above
python analysis.py all               # -> results-chr22/
python figures.py results-chr22      # -> results-chr22/figures/
```

The input VCF has to be cut to the same chromosomes: with a cache for some
chromosomes only, vepyr 0.11.0 stops on a whole-genome VCF even though the run
filters it. Chromosome 22 carries no ClinVar pathogenic or rare high-confidence
pLoF variant, so the trio step has nothing to look up there;
`HG002_CHROMS=4,6` (caches of about 15 GB) includes *F11* and *HLA-DQB1* and
exercises it. Results of a smoke run are not those of the paper.

## Rules worth knowing when reading the results

- A variant with no gnomAD frequency counts as rare (`af` = 0);
  `summary.json` reports such rare variants as `hc_rare_no_af`.
- The SpliceAI filter removes a canonical splice-site variant only when its
  highest SpliceAI delta score is below 0.2; splice-site variants without a
  score are kept (`hc_spliceai_unscored`).
- A pLoF record whose last-exon flag cannot be computed (no exon number) is
  neither flagged nor kept (`not_assessable`), so flagged + kept + not
  assessable gives the number of pLoF variants.
- Parental genotypes are looked up allele by allele: a multiallelic record in a
  parent's VCF is split and its genotype rewritten for each allele.
- The lookup matches chromosome, position, REF and ALT exactly. A parent who
  carries the same variant written differently (another representation of an
  indel) would be reported as `0/0` where the position lies in that parent's
  benchmark regions. For the 10 candidates of the reported run this was
  checked: the only parental records within 50 bp of a `0/0` call are other
  variants (SNVs 29 bp from the *OR5M3* deletion and 26 bp from *F11*).

## Results

`results/` holds the run reported in the paper (29 November 2026, vepyr 0.11.0,
polars-bio 0.38.0, polars 1.44.2, MacBook Air with Apple M2 and 24 GB, on mains
power): annotation 180.6 s with 8 workers, queries 61.6 s (41.5 s of it reading
the 12 files), 243.6 s for the whole session (`results/session.json`). The
annotated Parquet file is identical to that of the runs of 27 November and, in
all 33 columns written, to that of vepyr 0.10.0. Reading times of the remote
files vary between runs: the queries took 65.7 s and 87.6 s on 27 November.

The tier-3 files are not archived here. For ClinGen, the only one that changes
daily, a copy downloaded right after the reported run (file created
2026-11-29) has the 3,741 records that the run read (`results/sources.json`)
and SHA-256
`c223acfd441e126dd7eb2cd58368a0d3513f88d60b4a38eaa39b31cdcc39141e`; apart from
its date line it is identical to the file of 27 November.
