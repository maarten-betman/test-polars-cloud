"""run_polars_local.py — Polars single-node runner (lazy / streaming engine).

Scans the same local Parquet, runs the shared LazyFrame queries from polars_queries.py,
and forces execution with .collect() so we time the whole query (incl. the scan), not a
query plan. Correctness is checked against DuckDB's answer for the same query.

The *only* difference between this file and run_polars_cloud.py is where the data is
scanned from and whether we call `.collect()` or `.remote(ctx).collect()` — that shared
query definition is the whole point of the exercise.

Usage:
    python run_polars_local.py --sf 1 --runs 5
    python run_polars_local.py --sf 10 --streaming --queries q01 q06
"""
from __future__ import annotations

import argparse
import os
import resource

import polars as pl

import config
from harness import run_suite, record
from polars_queries import QUERIES, TABLES, cast_decimals_to_float
from reference import duckdb_reference


def collect_lf(lf: pl.LazyFrame, streaming: bool) -> pl.DataFrame:
    """Materialise a LazyFrame, selecting the streaming engine when asked.

    Polars renamed this knob across versions (`engine="streaming"` vs `streaming=True`),
    so we try the modern form first and fall back — keeps the runner working across the
    Polars versions a learner might have pinned.
    """
    if not streaming:
        return lf.collect()
    try:
        return lf.collect(engine="streaming")
    except TypeError:
        return lf.collect(streaming=True)


def scan_tables(sf: int) -> dict[str, pl.LazyFrame]:
    return {
        t: cast_decimals_to_float(pl.scan_parquet(config.local_table_glob(sf, t)))
        for t in TABLES
    }


def peak_rss_mb() -> float:
    # ru_maxrss is KiB on Linux, bytes on macOS. Assume Linux (the target environment).
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--sf", type=int, default=1)
    p.add_argument("--runs", type=int, default=5)
    p.add_argument("--queries", nargs="*", default=None)
    p.add_argument("--streaming", action="store_true", help="Use the streaming engine (lower memory, larger-than-RAM)")
    p.add_argument("--no-verify", action="store_true", help="Skip the DuckDB correctness check")
    args = p.parse_args()

    config.load_dotenv()
    qids = args.queries or config.query_ids()
    tables = scan_tables(args.sf)

    def make_runnable(qid: str):
        # Build the LazyFrame once; collecting re-executes it each run (incl. the scan).
        lf = QUERIES[qid](tables)
        return lambda: collect_lf(lf, args.streaming)

    runnables = {qid: make_runnable(qid) for qid in qids}
    reference = None if args.no_verify else duckdb_reference(args.sf, qids)

    engine = "streaming" if args.streaming else "in-memory"
    cfg = f"polars {pl.__version__}; local; {os.cpu_count()} cores; {engine}"
    rows = run_suite(
        engine="polars-local",
        sf=args.sf,
        config=cfg,
        runnables=runnables,
        reference=reference,
        runs=args.runs,
        cost_per_run=0.0,  # local = free
    )
    record(rows)
    # runs.parquet has a fixed schema (no memory column), so surface peak memory here.
    print(f"peak RSS this process: {peak_rss_mb():,.0f} MiB")


if __name__ == "__main__":
    main()
