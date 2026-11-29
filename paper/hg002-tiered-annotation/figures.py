#!/usr/bin/env python3
"""Supplementary figures for the HG002 three-tier annotation analysis.

Reads the tables written by ``analysis.py analyze`` from results/ and writes
vector PDFs (and PNG previews) to figures/. Monochrome, to match Figure 1.

    python figures.py                  # results/ -> figures/
    python figures.py results-chr22    # another results directory -> its figures/
"""

from __future__ import annotations

import hashlib
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import polars as pl  # noqa: E402


HERE = Path(__file__).resolve().parent
RESULTS = Path(sys.argv[1]) if len(sys.argv) > 1 else HERE / "results"
FIGURES = RESULTS / "figures" if len(sys.argv) > 1 else HERE / "figures"
# Each PDF records the SHA-256 of the summary.json of the run it is drawn from, so that the
# paper repository can check that its copy of Figure S4 matches its copy of the results.
# Without a creation date, the same results give the same PDF.
PDF_METADATA = {
    "Keywords": "results-sha256 "
    + hashlib.sha256((RESULTS / "summary.json").read_bytes()).hexdigest(),
    "CreationDate": None,
}

INK = "#111111"
MID = "#6b6b6b"
LIGHT = "#bdbdbd"
GRID = "#e6e6e6"
TIER_FILL = {
    "input": "#e6e6e6",
    "tier 1": "#bdbdbd",
    "tier 2": "#6b6b6b",
    "tier 3": "#111111",
}

plt.rcParams.update(
    {
        "font.family": "sans-serif",
        "font.sans-serif": ["Helvetica", "Arial", "DejaVu Sans"],
        "font.size": 8,
        "axes.edgecolor": MID,
        "axes.linewidth": 0.6,
        "axes.labelcolor": INK,
        "xtick.color": MID,
        "ytick.color": MID,
        "xtick.major.width": 0.6,
        "ytick.major.width": 0.6,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "pdf.fonttype": 42,
        "savefig.dpi": 300,
    }
)


def save(fig: plt.Figure, name: str) -> None:
    FIGURES.mkdir(exist_ok=True)
    fig.savefig(FIGURES / f"{name}.pdf", bbox_inches="tight", metadata=PDF_METADATA)
    fig.savefig(FIGURES / f"{name}.png", bbox_inches="tight", dpi=200)
    plt.close(fig)


def funnel() -> None:
    df = pl.read_csv(RESULTS / "funnel.tsv", separator="\t")
    fig, ax = plt.subplots(figsize=(6.4, 2.2))
    y = list(range(df.height))[::-1]
    labels = []
    for yi, (step, tier, n) in zip(y, df.iter_rows()):
        ax.barh(yi, n, height=0.62, color=TIER_FILL[tier], edgecolor="none")
        ax.text(
            n * 1.25,
            yi,
            f"{n:,}",
            va="center",
            ha="left",
            fontsize=7.5,
            color=INK,
            fontweight="bold",
        )
        labels.append(f"{step}  [{tier}]")
    ax.set_yticks(y)
    ax.set_yticklabels(labels, fontsize=7.5)
    ax.tick_params(axis="y", length=0)
    ax.set_xscale("log")
    ax.set_xlim(1, df["variants"].max() * 20)
    ax.spines["left"].set_visible(False)
    ax.xaxis.grid(True, color=GRID, linewidth=0.5)
    ax.set_axisbelow(True)
    ax.set_xlabel("variants (log scale)")
    save(fig, "figS_funnel")


LOEUF_SERIES = [
    ("Rare synonymous (reference)", LIGHT, "-", "o"),
    ("All pLoF, MANE Select", INK, "-", "o"),
]


def loeuf() -> None:
    dec = pl.read_csv(RESULTS / "loeuf_deciles.tsv", separator="\t")
    summ = pl.read_csv(RESULTS / "loeuf_summary.tsv", separator="\t")
    fig, (a, b) = plt.subplots(
        1, 2, figsize=(7.0, 2.6), gridspec_kw={"width_ratios": [1.15, 1]}
    )

    for name, color, ls, marker in LOEUF_SERIES:
        d = dec.filter(pl.col("category") == name).sort("decile")
        n = d["total"][0]
        a.plot(
            d["decile"] + 1,
            d["fraction"] * 100,
            color=color,
            linestyle=ls,
            linewidth=1.6,
            marker=marker,
            markersize=3.5,
            label=f"{name} (n={n:,})",
        )
    a.axhline(10, color=GRID, linewidth=0.8, zorder=0)
    a.set_xticks(range(1, 11))
    a.set_xlabel("gnomAD v4.1 LOEUF decile (1 = most constrained)")
    a.set_ylabel("% of variant-transcript pairs")
    a.yaxis.grid(True, color=GRID, linewidth=0.5)
    a.set_axisbelow(True)
    a.legend(
        frameon=False, fontsize=7, loc="lower left", bbox_to_anchor=(0, 1.0), ncol=1
    )

    order = summ["category"].to_list()
    ref = (
        summ.filter(pl.col("category").str.starts_with("Rare synonymous"))[
            "frac_constrained"
        ][0]
        * 100
    )
    for i, row in enumerate(summ.iter_rows(named=True)):
        yi = len(order) - 1 - i
        if row["n"] == 0:
            continue
        x = row["frac_constrained"] * 100
        b.plot(
            [row["ci_low"] * 100, row["ci_high"] * 100],
            [yi, yi],
            color=MID,
            linewidth=1.2,
        )
        b.plot(
            x,
            yi,
            "o",
            color=INK if "pLoF" in row["category"] else MID,
            markersize=5,
            markeredgecolor="white",
            markeredgewidth=1,
        )
        p = row["fisher_p"]
        tag = (
            ""
            if row["category"].startswith("Rare synonymous")
            else (f"p={p:.1g}" if p < 0.05 else "n.s.")
        )
        b.text(
            101,
            yi,
            f"n={row['n']:,}  {tag}",
            va="center",
            ha="left",
            fontsize=6.5,
            color=MID,
            clip_on=False,
        )
    b.axvline(ref, color=LIGHT, linewidth=1, zorder=0)
    b.set_yticks(range(len(order)))
    b.set_yticklabels([o.replace(">=", "\u2265") for o in order[::-1]], fontsize=7)
    b.set_xlim(0, 100)
    b.set_xlabel("% in the two most constrained deciles (95% CI)")
    b.xaxis.grid(True, color=GRID, linewidth=0.5)
    b.set_axisbelow(True)
    fig.tight_layout(w_pad=2.5)
    save(fig, "figS_loeuf")


def callability() -> None:
    cal = pl.read_csv(
        RESULTS / "callability.tsv", separator="\t", infer_schema_length=50000
    )
    clin = cal.filter(pl.col("ClinGen").is_not_null())
    fig, (a, b) = plt.subplots(
        1, 2, figsize=(7.0, 3.0), gridspec_kw={"width_ratios": [1, 1.25]}
    )

    bins = [
        ("\u2265 99%", 0.99, 1.01),
        ("90\u201399%", 0.9, 0.99),
        ("50\u201390%", 0.5, 0.9),
        ("< 50%", -0.01, 0.5),
    ]
    for j, (df, color, label) in enumerate(
        (
            (cal, LIGHT, "all MANE Select genes"),
            (clin, INK, "ClinGen genes (Moderate+)"),
        )
    ):
        n = df.height
        pct = [
            100
            * df.filter(
                (pl.col("callable_frac") >= lo) & (pl.col("callable_frac") < hi)
            ).height
            / n
            for _, lo, hi in bins
        ]
        y = [len(bins) - 1 - i + (0.18 if j == 0 else -0.18) for i in range(len(bins))]
        a.barh(y, pct, height=0.34, color=color, label=f"{label} (n={n:,})")
        for yi, v in zip(y, pct):
            a.text(v + 1.5, yi, f"{v:.1f}%", va="center", fontsize=6.5, color=INK)
    a.set_yticks(range(len(bins)))
    a.set_yticklabels([b_[0] for b_ in bins][::-1])
    a.set_ylabel("MANE CDS in HG002 benchmark")
    a.set_xlabel("% of genes")
    a.set_xlim(0, 105)
    a.xaxis.grid(True, color=GRID, linewidth=0.5)
    a.set_axisbelow(True)
    a.legend(frameon=False, fontsize=6.5, loc="center right")

    low = clin.sort("callable_frac").head(20)
    y = list(range(low.height))[::-1]
    for yi, row in zip(y, low.iter_rows(named=True)):
        b.plot([0, 100], [yi, yi], color=GRID, linewidth=0.5, zorder=0)
        b.plot(
            row["difficult_frac"] * 100,
            yi,
            "o",
            markersize=5,
            markerfacecolor="white",
            markeredgecolor=MID,
            markeredgewidth=1.1,
        )
        b.plot(row["callable_frac"] * 100, yi, "o", markersize=4.5, color=INK)
        if row["falsedup_frac"] and row["falsedup_frac"] > 0:
            b.text(
                103, yi, "false dup.", va="center", fontsize=6, color=MID, clip_on=False
            )
    b.set_yticks(y)
    b.set_yticklabels(
        [f"{r['SYMBOL']} ({r['MOI']})" for r in low.iter_rows(named=True)],
        fontsize=6.5,
        style="italic",
    )
    b.set_xlim(-3, 103)
    b.set_xlabel("% of MANE CDS")
    b.plot([], [], "o", color=INK, markersize=4.5, label="in HG002 benchmark")
    b.plot(
        [],
        [],
        "o",
        markerfacecolor="white",
        markeredgecolor=MID,
        label="in GIAB difficult regions",
    )
    b.legend(
        frameon=False,
        fontsize=6.5,
        loc="upper center",
        bbox_to_anchor=(0.5, 1.12),
        ncol=2,
    )
    b.spines["left"].set_visible(False)
    b.tick_params(axis="y", length=0)
    fig.tight_layout(w_pad=2.0)
    save(fig, "figS_callability")


def summary() -> None:
    """One three-panel figure for the condensed supplementary section."""
    fun = pl.read_csv(RESULTS / "funnel.tsv", separator="\t")
    dec = pl.read_csv(RESULTS / "loeuf_deciles.tsv", separator="\t")
    summ = pl.read_csv(RESULTS / "loeuf_summary.tsv", separator="\t")
    cal = pl.read_csv(
        RESULTS / "callability.tsv", separator="\t", infer_schema_length=50000
    )
    fig, (a, b, c) = plt.subplots(
        1, 3, figsize=(7.2, 2.5), gridspec_kw={"width_ratios": [1.05, 1, 1.05]}
    )

    steps = fun.slice(2, 4)
    names = [
        "pLoF, MANE Select",
        "+ tier 1 filters",
        "+ tier 2 filters",
        "+ tier 3 filters",
    ]
    y = list(range(steps.height))[::-1]
    for yi, name, (_, tier, n) in zip(y, names, steps.iter_rows()):
        a.barh(yi, n, height=0.6, color=TIER_FILL[tier], edgecolor="none")
        a.text(n + 3, yi, f"{n}", va="center", fontsize=7, color=INK, fontweight="bold")
    a.set_yticks(y)
    a.set_yticklabels(names, fontsize=7)
    a.tick_params(axis="y", length=0)
    a.spines["left"].set_visible(False)
    a.set_xlim(0, steps["variants"].max() * 1.2)
    a.set_xlabel("variants")
    a.xaxis.grid(True, color=GRID, linewidth=0.5)
    a.set_axisbelow(True)
    a.set_title(
        "a  Loss of function by tier", fontsize=8, loc="left", fontweight="bold"
    )

    syn = summ.filter(pl.col("category").str.starts_with("Rare synonymous")).row(
        0, named=True
    )
    plof = summ.filter(pl.col("category") == "All pLoF, MANE Select").row(0, named=True)
    # The two most constrained deciles: the legend gives the share of variants in
    # them, and the Fisher test compares these shares.
    b.axvspan(0.5, 2.5, color="#efefef", linewidth=0, zorder=0)
    for name, color, label, row in (
        ("Rare synonymous (reference)", LIGHT, "rare synonymous", syn),
        ("All pLoF, MANE Select", INK, "pLoF", plof),
    ):
        d = dec.filter(pl.col("category") == name).sort("decile")
        b.plot(
            d["decile"] + 1,
            d["fraction"] * 100,
            color=color,
            linewidth=1.6,
            marker="o",
            markersize=3,
            label=f"{label} {100 * row['frac_constrained']:.1f}%",
        )
    b.set_xticks(range(1, 11))
    b.set_xlim(0.5, 10.5)
    b.tick_params(axis="x", labelsize=6.5)
    b.set_xlabel("LOEUF decile (1 = most constrained)")
    b.set_ylabel("% of variants")
    b.yaxis.grid(True, color=GRID, linewidth=0.5)
    b.set_axisbelow(True)
    b.set_ylim(top=26)
    b.legend(
        frameon=False,
        fontsize=6.5,
        loc="upper left",
        title="in deciles 1\u20132",
        title_fontsize=6.5,
        alignment="left",
    )
    b.set_title(
        f"b  Selection in one genome (p = {plof['fisher_p']:.1g})",
        fontsize=8,
        loc="left",
        fontweight="bold",
    )

    low = cal.filter(pl.col("ClinGen").is_not_null()).sort("callable_frac").head(12)
    y = list(range(low.height))[::-1]
    for yi, row in zip(y, low.iter_rows(named=True)):
        c.plot([0, 100], [yi, yi], color=GRID, linewidth=0.5, zorder=0)
        c.plot(
            row["difficult_frac"] * 100,
            yi,
            "o",
            markersize=4.5,
            markerfacecolor="white",
            markeredgecolor=MID,
            markeredgewidth=1,
        )
        c.plot(row["callable_frac"] * 100, yi, "o", markersize=4, color=INK)
    c.set_yticks(y)
    c.set_yticklabels(low["SYMBOL"].to_list(), fontsize=6.5, style="italic")
    c.tick_params(axis="y", length=0)
    c.spines["left"].set_visible(False)
    c.set_xlim(-4, 104)
    c.set_xlabel("% of MANE CDS")
    c.plot([], [], "o", color=INK, markersize=4, label="in benchmark")
    c.plot(
        [],
        [],
        "o",
        markerfacecolor="white",
        markeredgecolor=MID,
        label="in difficult regions",
    )
    c.legend(
        frameon=False,
        fontsize=6,
        loc="upper center",
        bbox_to_anchor=(0.45, -0.2),
        ncol=2,
        handletextpad=0.2,
        columnspacing=0.8,
    )
    n_low = cal.filter(
        pl.col("ClinGen").is_not_null(), pl.col("callable_frac") < 0.9
    ).height
    c.set_title(
        f"c  ClinGen genes < 90% callable: {n_low}",
        fontsize=8,
        loc="left",
        fontweight="bold",
    )
    fig.tight_layout(w_pad=1.2)
    save(fig, "figS_hg002_summary")


if __name__ == "__main__":
    summary()
    funnel()
    loeuf()
    callability()
    print(f"figures written to {FIGURES}")
