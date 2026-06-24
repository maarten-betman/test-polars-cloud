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
    """Normalise any engine's result into a sorted Polars DataFrame for correctness checks.

    Cross-engine results disagree on *dtype* even when the values match: DuckDB returns
    DECIMAL for monetary sums, Polars may return Float64 or Decimal at a different scale,
    and counts come back as Int64 here / UInt32 there. We therefore cast every numeric
    column (incl. Decimal) to Float64, then sort by all columns so equal rows line up
    regardless of the order the engine happened to emit them in.
    """
    if isinstance(result, pl.DataFrame):
        df = result
    else:  # Arrow table, list of rows, etc.
        df = pl.from_arrow(result) if hasattr(result, "schema") else pl.DataFrame(result)
    casts = [
        pl.col(c).cast(pl.Float64)
        for c, dt in df.schema.items()
        if dt.is_numeric() or isinstance(dt, pl.Decimal)
    ]
    if casts:
        df = df.with_columns(casts)
    return df.sort(by=df.columns)


def is_correct(candidate: Any, reference: pl.DataFrame, tol: float = 1e-6) -> bool:
    """True if `candidate` matches `reference` (already to_comparable'd) within tolerance.

    Compares column-by-column *by position*, not by name — engines disagree on output
    column names (e.g. `sum(l_quantity)` vs an auto-name) while agreeing on values.
    Numeric columns use a relative+absolute tolerance so float-rounding on large sums
    doesn't read as a wrong answer; a real logic error (different counts, missing rows)
    still trips it.
    """
    try:
        cand = to_comparable(candidate)
        if cand.shape != reference.shape:
            return False
        for cc, rc in zip(cand.columns, reference.columns):
            cs, rs = cand[cc], reference[rc]
            if rs.dtype == pl.Float64:  # numeric (everything numeric was cast to f64)
                diff = (cs - rs).abs()
                allowed = tol + tol * rs.abs()
                if (diff > allowed).any():
                    return False
            elif not cs.equals(rs):
                return False
        return True
    except Exception:
        return False


def _rowcount(result: Any) -> int:
    try:
        return to_comparable(result).height
    except Exception:
        try:
            return len(result)
        except Exception:
            return -1


def run_suite(
    *,
    engine: str,
    sf: int,
    config: str,
    runnables: dict[str, Callable[[], Any]],
    reference: dict[str, pl.DataFrame] | None = None,
    runs: int = 5,
    cost_per_run: Callable[[float], float] | float | None = None,
) -> list[RunRow]:
    """Run one engine over a set of queries and return the RunRows (does not persist).

    `runnables` maps a query id -> a zero-arg callable that executes that one query and
    returns its result (Arrow table / Polars DataFrame / list of rows). The callable is
    invoked `runs` times; run 0 is the cold run. Correctness is judged once, on run 0's
    result, against `reference[qid]` (skipped -> correct=None when no reference given,
    e.g. when this engine *is* the reference). One RunRow is emitted per run so warm/cold
    and variance stay visible in the output.

    `cost_per_run` is either a flat $/run, or a callable mapping wall_ms -> $ (used by the
    cloud engines to bill by wall-clock), or None for free local engines.
    """
    ts = time.time()
    rows: list[RunRow] = []
    for qid, fn in runnables.items():
        timed = time_query(fn, runs)  # [(wall_ms, result), ...]
        first_result = timed[0][1]
        rowcnt = _rowcount(first_result)
        correct = is_correct(first_result, reference[qid]) if reference else None
        for run_idx, (wall_ms, _res) in enumerate(timed):
            cost = cost_per_run(wall_ms) if callable(cost_per_run) else cost_per_run
            rows.append(
                RunRow(
                    engine=engine,
                    sf=sf,
                    query=qid,
                    run_idx=run_idx,
                    wall_ms=wall_ms,
                    rows=rowcnt,
                    correct=correct,
                    config=config,
                    est_cost_usd=cost,
                    ts=ts,
                )
            )
        flag = "" if correct is None else ("  OK" if correct else "  WRONG")
        wall_min = min(w for w, _ in timed)
        print(f"{engine:18s} {qid}  min={wall_min:8.1f} ms  rows={rowcnt}{flag}")
    return rows


def record(rows: list[RunRow]) -> None:
    RESULTS.parent.mkdir(parents=True, exist_ok=True)
    new = pl.DataFrame([dataclasses.asdict(r) for r in rows])
    if RESULTS.exists():
        new = pl.concat([pl.read_parquet(RESULTS), new], how="vertical_relaxed")
    new.write_parquet(RESULTS)
    print(f"recorded {len(rows)} rows -> {RESULTS}")
