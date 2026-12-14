"""output_vcf keeps the input's FORMAT and sample columns.

Two shapes used to lose them: a multisample input, whose FORMAT values the
reader nests in a ``genotypes`` struct, and a single-sample input whose FORMAT
key collides with an INFO key (the reader renames the column ``fmt_DP``, which
used to turn the sample into one called ``fmt``).
"""

from pathlib import Path

import pytest

import vepyr


FIXTURE = Path(__file__).parent / "data" / "alt_dot_reference_merged"

HEADER = """##fileformat=VCFv4.2
##FILTER=<ID=PASS,Description="All filters passed">
##contig=<ID=21>
"""

TWO_SAMPLE_VCF = (
    HEADER
    + """##FORMAT=<ID=GT,Number=1,Type=String,Description="Genotype">
##FORMAT=<ID=DP,Number=1,Type=Integer,Description="Read depth">
#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\tS1\tS2
21\t25587759\t.\tT\tA\t.\t.\t.\tGT:DP\t0/1:12\t1/1:7
21\t25587762\t.\tT\tA\t.\t.\t.\tGT:DP\t./.:.\t0/0:30
"""
)

SHARED_DP_VCF = (
    HEADER
    + """##INFO=<ID=DP,Number=1,Type=Integer,Description="Total depth">
##FORMAT=<ID=GT,Number=1,Type=String,Description="Genotype">
##FORMAT=<ID=DP,Number=1,Type=Integer,Description="Read depth">
#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\tNA12878
21\t25587759\t.\tT\tA\t.\t.\tDP=40\tGT:DP\t0/1:12
21\t25587762\t.\tT\tA\t.\t.\tDP=31\tGT:DP\t1/1:9
"""
)


def annotate(tmp_path, content):
    source = tmp_path / "input.vcf"
    source.write_text(content)
    output = tmp_path / "output.vcf"
    vepyr.annotate(
        str(source),
        str(FIXTURE / "cache"),
        reference_fasta=str(FIXTURE / "reference.fa.gz"),
        expected_cache_version="116",
        output_vcf=str(output),
        show_progress=False,
    )
    return output.read_text().splitlines()


def chrom_line(lines):
    return next(line for line in lines if line.startswith("#CHROM")).split("\t")


def sample_columns(lines):
    return [line.split("\t")[8:] for line in lines if line and not line.startswith("#")]


def format_declaration(lines, key):
    return next(line for line in lines if line.startswith(f"##FORMAT=<ID={key},"))


@pytest.mark.parametrize(
    "content,samples,expected",
    [
        pytest.param(
            TWO_SAMPLE_VCF,
            ["S1", "S2"],
            [["GT:DP", "0/1:12", "1/1:7"], ["GT:DP", "./.:.", "0/0:30"]],
            id="two-samples",
        ),
        pytest.param(
            SHARED_DP_VCF,
            ["NA12878"],
            [["GT:DP", "0/1:12"], ["GT:DP", "1/1:9"]],
            id="format-dp-shares-an-info-id",
        ),
    ],
)
def test_output_vcf_keeps_sample_columns(tmp_path, content, samples, expected):
    lines = annotate(tmp_path, content)

    assert chrom_line(lines)[8:] == ["FORMAT", *samples]
    assert sample_columns(lines) == expected
    assert "Type=Integer" in format_declaration(lines, "DP")
    for line in lines:
        if line and not line.startswith("#"):
            assert "CSQ=" in line.split("\t")[7]
