"""compare.py — turn results/runs.parquet into a comparison view.

Reads every engine's recorded runs and produces, for a chosen scale factor:
  * a grouped bar chart of MEDIAN wall-time per query per engine,
  * a cost-vs-latency scatter (median wall-time vs median est_cost_usd per engine),
  * a Markdown summary table (also printed) for pasting into the README.

Methodology reminders baked into the output:
  * we report the MEDIAN over warm runs and the MIN, and call out run 0 (cold) separately,
  * compute is NOT equalised across engines — every point is "this engine on this config",
    which is why config + est_cost travel with every number.

Usage:
    python compare.py --sf 10
    python compare.py --sf 10 --runs-file results/runs.parquet --out results/
"""
from __future__ import annotations

import argparse
import pathlib

import polars as pl

from config import RESULTS_DIR
from harness import RESULTS


def load(runs_file: pathlib.Path, sf: int) -> pl.DataFrame:
    if not runs_file.exists():
        raise SystemExit(f"no results at {runs_file} — run the engines first")
    df = pl.read_parquet(runs_file).filter(pl.col("sf") == sf)
    if df.is_empty():
        raise SystemExit(f"no rows for sf={sf} in {runs_file}")
    return df


def summarise(df: pl.DataFrame) -> pl.DataFrame:
    """Per (engine, query): median & min over WARM runs (run_idx > 0), plus the cold run.

    Falls back to using all runs when only a single run per query was recorded.
    """
    warm = df.filter(pl.col("run_idx") > 0)
    warm = warm if not warm.is_empty() else df
    cold = df.filter(pl.col("run_idx") == 0)
    agg = (
        warm.group_by("engine", "query")
        .agg(
            pl.col("wall_ms").median().alias("median_ms"),
            pl.col("wall_ms").min().alias("min_ms"),
            pl.col("est_cost_usd").median().alias("median_cost_usd"),
            pl.col("correct").first().alias("correct"),
            pl.col("config").first().alias("config"),
        )
    )
    cold_ms = cold.group_by("engine", "query").agg(pl.col("wall_ms").first().alias("cold_ms"))
    return agg.join(cold_ms, on=["engine", "query"], how="left").sort("query", "engine")


def bar_chart(summary: pl.DataFrame, sf: int, out: pathlib.Path) -> None:
    import matplotlib
    matplotlib.use("Agg")  # headless
    import matplotlib.pyplot as plt

    engines = sorted(summary["engine"].unique().to_list())
    queries = sorted(summary["query"].unique().to_list())
    x = range(len(queries))
    width = 0.8 / max(len(engines), 1)

    fig, ax = plt.subplots(figsize=(max(12, len(queries) * 0.6), 6))
    for i, eng in enumerate(engines):
        sub = summary.filter(pl.col("engine") == eng)
        lookup = dict(zip(sub["query"].to_list(), sub["median_ms"].to_list()))
        heights = [lookup.get(q, 0) for q in queries]
        ax.bar([xi + i * width for xi in x], heights, width, label=eng)

    ax.set_yscale("log")  # single-node vs distributed spans orders of magnitude
    ax.set_xticks([xi + width * (len(engines) - 1) / 2 for xi in x])
    ax.set_xticklabels(queries, rotation=45, ha="right")
    ax.set_ylabel("median wall-time (ms, log scale)")
    ax.set_title(f"TPC-H median wall-time per query @ SF{sf} (compute NOT equalised)")
    ax.legend()
    fig.tight_layout()
    dest = out / f"bar_median_sf{sf}.png"
    fig.savefig(dest, dpi=120)
    plt.close(fig)
    print("wrote", dest)


def scatter_cost_latency(summary: pl.DataFrame, sf: int, out: pathlib.Path) -> None:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    # One point per engine: total median wall-time vs total median est cost across queries.
    per_engine = summary.group_by("engine").agg(
        pl.col("median_ms").sum().alias("total_median_ms"),
        pl.col("median_cost_usd").sum().alias("total_cost_usd"),
    )
    fig, ax = plt.subplots(figsize=(8, 6))
    for row in per_engine.iter_rows(named=True):
        cost = row["total_cost_usd"] if row["total_cost_usd"] is not None else 0.0
        ax.scatter(row["total_median_ms"], cost, s=80)
        ax.annotate(row["engine"], (row["total_median_ms"], cost),
                    textcoords="offset points", xytext=(6, 6))
    ax.set_xlabel("total median wall-time across 22 queries (ms)")
    ax.set_ylabel("total estimated cost (USD)")
    ax.set_title(f"Cost vs latency @ SF{sf} (free local engines sit on the $0 axis)")
    fig.tight_layout()
    dest = out / f"cost_latency_sf{sf}.png"
    fig.savefig(dest, dpi=120)
    plt.close(fig)
    print("wrote", dest)


def markdown_table(summary: pl.DataFrame, sf: int) -> str:
    """A compact per-engine rollup: total median time, correctness pass rate, est cost."""
    roll = (
        summary.group_by("engine")
        .agg(
            pl.col("median_ms").sum().round(1).alias("total_median_ms"),
            pl.col("median_cost_usd").sum().alias("total_cost_usd"),
            pl.col("correct").mean().alias("frac_correct"),
            pl.col("config").first().alias("config"),
        )
        .sort("total_median_ms")
    )
    lines = [
        f"### TPC-H summary @ SF{sf}",
        "",
        "| engine | total median ms | est cost (USD) | correct | config |",
        "| --- | ---: | ---: | ---: | --- |",
    ]
    for r in roll.iter_rows(named=True):
        cost = "free" if not r["total_cost_usd"] else f"${r['total_cost_usd']:.4f}"
        if r["frac_correct"] is None:
            correct = "n/a"
        else:
            correct = f"{r['frac_correct'] * 100:.0f}%"
        lines.append(
            f"| {r['engine']} | {r['total_median_ms']:.1f} | {cost} | {correct} | {r['config']} |"
        )
    return "\n".join(lines)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--sf", type=int, required=True)
    p.add_argument("--runs-file", type=pathlib.Path, default=RESULTS)
    p.add_argument("--out", type=pathlib.Path, default=RESULTS_DIR)
    args = p.parse_args()

    args.out.mkdir(parents=True, exist_ok=True)
    df = load(args.runs_file, args.sf)
    summary = summarise(df)

    bar_chart(summary, args.sf, args.out)
    scatter_cost_latency(summary, args.sf, args.out)

    md = markdown_table(summary, args.sf)
    md_dest = args.out / f"summary_sf{args.sf}.md"
    md_dest.write_text(md + "\n")
    print("wrote", md_dest)
    print("\n" + md)


if __name__ == "__main__":
    main()
