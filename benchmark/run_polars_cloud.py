"""run_polars_cloud.py — Polars distributed engine on Azure AKS.

READ docs/polars-cloud-aks.md FIRST. The product moved recently; that file is the pinned
authority over training-data assumptions, and the live getting-started guide at
https://cloud.pola.rs is authoritative over both.

This runner is intentionally almost identical to run_polars_local.py — it imports the SAME
LazyFrame queries from polars_queries.py. The only differences are:
  1. tables are scanned from ADLS Gen2 (abfss://) instead of local disk, and
  2. each query runs via `lf.remote(ctx).collect()` on the AKS cluster instead of `.collect()`.

Auth/data path: the engine reads ADLS via Azure Workload Identity (no static keys) — see
infra/. Connection is made to the scheduler deployed by the Helm chart.

Usage (after `terraform apply` + Helm install + `cloud.pola.rs` service account):
    POLARS_COMPUTE_ADDRESS=<scheduler-addr> python run_polars_cloud.py --sf 10 --runs 5
    python run_polars_cloud.py --sf 100 --no-verify   # SF100 needs local data to verify; skip it
"""
from __future__ import annotations

import argparse
import glob
import os

import polars as pl

import config
from harness import run_suite, record
from polars_queries import QUERIES, TABLES, cast_decimals_to_float


def make_context(compute_address: str):
    """Construct the Polars Cloud cluster context.

    BETA CAVEAT: per docs/polars-cloud-aks.md, the `polars_cloud` client surface and the
    context-construction call (`ClusterContext(compute_address=...)`) are the single most
    likely thing to have changed. If this raises, check the live getting-started guide at
    https://cloud.pola.rs and update this call + the doc, noting the discrepancy here.
    """
    try:
        import polars_cloud as pc
    except ImportError as e:  # pragma: no cover - depends on user env
        raise SystemExit(
            "polars_cloud is not installed. `pip install polars-cloud` and ensure the AKS "
            "cluster + Helm release are up (see infra/ and docs/polars-cloud-aks.md)."
        ) from e
    return pc.ClusterContext(compute_address=compute_address)


def scan_tables(sf: int) -> dict[str, pl.LazyFrame]:
    # Same scan_parquet call as the local runner, just pointed at abfss:// instead of disk.
    return {
        t: cast_decimals_to_float(pl.scan_parquet(config.adls_table_uri(sf, t)))
        for t in TABLES
    }


def maybe_reference(sf: int, qids: list[str], no_verify: bool):
    """Build the DuckDB reference from LOCAL Parquet if present; otherwise skip with a note.

    Verifying the distributed engine still uses DuckDB-on-local-data as the oracle. That
    requires the local SF<sf> data to exist — fine at SF1/SF10, usually skipped at SF100.
    """
    if no_verify:
        return None
    if not glob.glob(config.local_table_glob(sf, "lineitem")):
        print(f"[warn] no local sf{sf} data found -> skipping correctness check "
              f"(generate it locally or pass --no-verify to silence)")
        return None
    from reference import duckdb_reference
    return duckdb_reference(sf, qids)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--sf", type=int, default=10)
    p.add_argument("--runs", type=int, default=5)
    p.add_argument("--queries", nargs="*", default=None)
    p.add_argument("--no-verify", action="store_true")
    p.add_argument("--compute-address", default=os.environ.get("POLARS_COMPUTE_ADDRESS", ""),
                   help="Scheduler address (default $POLARS_COMPUTE_ADDRESS)")
    # Cost model inputs (rough, documented assumptions — see README §cost).
    p.add_argument("--nodes", type=int, default=int(os.environ.get("AKS_WORKER_NODES", "2")),
                   help="Worker nodes active during the run (for cost estimate)")
    p.add_argument("--node-usd-per-hr", type=float, default=float(os.environ.get("AKS_NODE_USD_PER_HR", "0.40")),
                   help="On-demand $/hr for one worker VM (e.g. Standard_D8s_v5 ~ $0.40/hr in West Europe)")
    args = p.parse_args()

    config.load_dotenv()
    qids = args.queries or config.query_ids()

    if not args.compute_address:
        raise SystemExit("Set --compute-address or $POLARS_COMPUTE_ADDRESS to the scheduler address.")

    ctx = make_context(args.compute_address)
    tables = scan_tables(args.sf)

    def make_runnable(qid: str):
        lf = QUERIES[qid](tables)
        # The one line that differs from the local runner: execute on the cluster.
        return lambda: lf.remote(ctx).collect()

    runnables = {qid: make_runnable(qid) for qid in qids}
    reference = maybe_reference(args.sf, qids, args.no_verify)

    # Cost: AKS worker VM time. The Polars engine vCPU-hours are free within the BETA free
    # tier (first 10,000 vCPU-hr/month — see docs/polars-cloud-aks.md), so within that tier
    # the marginal cost is just the VMs you're paying Azure for while the run executes.
    def cost_per_run(wall_ms: float) -> float:
        return args.nodes * args.node_usd_per_hr * (wall_ms / 3_600_000.0)

    cfg = (f"polars-cloud {pl.__version__}; AKS; {args.nodes}x worker @ "
           f"${args.node_usd_per_hr:.2f}/hr; distributed")
    rows = run_suite(
        engine="polars-cloud",
        sf=args.sf,
        config=cfg,
        runnables=runnables,
        reference=reference,
        runs=args.runs,
        cost_per_run=cost_per_run,
    )
    record(rows)


if __name__ == "__main__":
    main()
