"""run_duckdb.py — DuckDB single-node runner (and the correctness reference).

DuckDB reads the same Parquet every other engine reads (here: from local disk; it can
also read ADLS via the `azure` extension). It runs the canonical SQL in benchmark/queries
and is the baseline against which the other engines' answers are checked, so its own rows
are recorded with correct=None (it cannot be "wrong" against itself).

Usage:
    python run_duckdb.py --sf 1 --runs 5
    python run_duckdb.py --sf 10 --queries q01 q06 q22
"""
from __future__ import annotations

import argparse
import os

import duckdb

import config
from harness import run_suite, record
from reference import _connect


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--sf", type=int, default=1, help="TPC-H scale factor (data must exist locally)")
    p.add_argument("--runs", type=int, default=5, help="Repeats per query (run 0 is cold)")
    p.add_argument("--queries", nargs="*", default=None, help="Subset of query ids, e.g. q01 q06")
    args = p.parse_args()

    config.load_dotenv()
    qids = args.queries or config.query_ids()

    # One connection for the whole suite, with the 8 tables registered as views over the
    # local Parquet. We deliberately reuse the connection across runs (rather than the
    # literal "connection per run") so warm runs actually exercise a warm cache — that is
    # the warm/cold distinction the methodology cares about. Run 0 remains the cold run.
    con = _connect(args.sf)

    def make_runnable(sql: str):
        # .pl() fully materialises the result into a Polars DataFrame, so we time the
        # whole query incl. the Parquet scan (not just planning). We avoid .arrow(), which
        # in recent DuckDB returns a streaming RecordBatchReader that the next query on the
        # same connection invalidates before we can read row counts off it.
        return lambda: con.execute(sql).pl()

    runnables = {qid: make_runnable(config.read_sql(qid)) for qid in qids}

    cfg = f"duckdb {duckdb.__version__}; local; {os.cpu_count()} cores"
    rows = run_suite(
        engine="duckdb",
        sf=args.sf,
        config=cfg,
        runnables=runnables,
        reference=None,            # DuckDB IS the reference
        runs=args.runs,
        cost_per_run=0.0,          # local = free (record the machine spec in `config`)
    )
    con.close()
    record(rows)


if __name__ == "__main__":
    main()
