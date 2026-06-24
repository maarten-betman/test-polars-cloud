"""harness.py — shared timing/repeat/correctness plumbing for the local Python runners.

Each runner (DuckDB, Polars local, Polars Cloud) supplies a callable that executes one
query and returns an Arrow table / list of rows. The harness handles repeats, warm/cold
separation, correctness vs a reference, and appends rows to results/runs.parquet.
"""
from __future__ import annotations
import time, dataclasses, pathlib
from typing import Callable, Any
import polars as pl

RESULTS = pathlib.Path(__file__).parent / "results" / "runs.parquet"


@dataclasses.dataclass
class RunRow:
    engine: str
    sf: int
    query: str
    run_idx: int
    wall_ms: float
    rows: int
    correct: bool | None
    config: str
    est_cost_usd: float | None
    ts: float


def time_query(fn: Callable[[], Any], runs: int = 5) -> list[tuple[float, Any]]:
    """Run fn() `runs` times; return (wall_ms, result) per run. Run 0 is the cold run."""
    out = []
    for _ in range(runs):
        t0 = time.perf_counter()
        res = fn()
        out.append(((time.perf_counter() - t0) * 1000, res))
    return out


def to_comparable(result: Any) -> pl.DataFrame:
    """Normalise any engine's result into a sorted Polars DataFrame for correctness checks."""
    if isinstance(result, pl.DataFrame):
        df = result
    else:  # Arrow table, list of rows, etc.
        df = pl.from_arrow(result) if hasattr(result, "schema") else pl.DataFrame(result)
    return df.sort(by=df.columns)


def is_correct(candidate: Any, reference: pl.DataFrame, tol: float = 1e-6) -> bool:
    try:
        cand = to_comparable(candidate)
        if cand.shape != reference.shape:
            return False
        # numeric-tolerant comparison
        for c in reference.columns:
            if reference[c].dtype.is_numeric():
                if (cand[c] - reference[c]).abs().max() > tol:
                    return False
            elif not cand[c].equals(reference[c]):
                return False
        return True
    except Exception:
        return False


def record(rows: list[RunRow]) -> None:
    RESULTS.parent.mkdir(parents=True, exist_ok=True)
    new = pl.DataFrame([dataclasses.asdict(r) for r in rows])
    if RESULTS.exists():
        new = pl.concat([pl.read_parquet(RESULTS), new], how="vertical_relaxed")
    new.write_parquet(RESULTS)
    print(f"recorded {len(rows)} rows -> {RESULTS}")
