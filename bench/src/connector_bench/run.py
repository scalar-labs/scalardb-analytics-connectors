"""Running a workload's queries through each way of reading a Data Source, profiled by DuckDB."""

import math
import os
from dataclasses import dataclass, field
from pathlib import Path

import duckdb


@dataclass
class ReadPath:
    """One way of reading a Data Source: the statements that attach it as the catalog `source`."""

    name: str
    setup: list[str]


@dataclass
class QueryOutcome:
    """A query through one read path: its profile per run, or the error that stopped it.

    `rows` is the result of the first run, which the paths' results are compared by.
    """

    profiles: list[Path] = field(default_factory=list)
    rows: list[tuple] | None = None
    error: str | None = None


def run_path(
    path: ReadPath,
    schema: str,
    queries: list[tuple[str, str]],
    runs: int,
    profile_dir: Path,
) -> dict[str, QueryOutcome]:
    """Runs each query `runs` times through one read path, in one DuckDB database of its own.

    DuckDB's profiler writes one JSON file per run under `profile_dir/<path>/`. A query that
    fails is not run again, and the path goes on to the next query.
    """
    directory = profile_dir / path.name
    directory.mkdir(parents=True, exist_ok=True)
    # The extension reads its ADBC driver directory from the environment when it loads.
    if "ADBC_DRIVER_DIRECTORY" in os.environ:
        os.environ.setdefault(
            "SCALARDB_ANALYTICS_ADBC_DRIVER_DIRECTORY", os.environ["ADBC_DRIVER_DIRECTORY"]
        )
    outcomes: dict[str, QueryOutcome] = {}
    with duckdb.connect(config={"allow_unsigned_extensions": "true"}) as con:
        for statement in path.setup:
            con.execute(statement)
        con.execute(f"USE source.{schema}")
        con.execute("SET profiling_mode = 'detailed'")
        con.execute("PRAGMA enable_profiling = 'json'")
        for name, text in queries:
            outcome = outcomes[name] = QueryOutcome()
            for run in range(1, runs + 1):
                profile = directory / f"{name}-{run}.json"
                con.execute(f"SET profiling_output = '{profile}'")
                try:
                    rows = con.execute(text).fetchall()
                except duckdb.Error as error:
                    outcome.error = str(error)
                    break
                outcome.profiles.append(profile)
                if run == 1:
                    outcome.rows = rows
            print(f"{path.name} {name}: {outcome.error or 'done'}", flush=True)
    return outcomes


def same_rows(left: list[tuple], right: list[tuple]) -> bool:
    """Whether two results are equal, comparing floating-point values with a relative tolerance.

    Floating-point aggregates, such as the averages of TPC-H, can differ in their last digits
    with the order DuckDB's threads combine partial results in.
    """
    if len(left) != len(right):
        return False
    for left_row, right_row in zip(left, right, strict=True):
        if len(left_row) != len(right_row):
            return False
        for a, b in zip(left_row, right_row, strict=True):
            if isinstance(a, float) and isinstance(b, float):
                if not math.isclose(a, b, rel_tol=1e-9):
                    return False
            elif a != b:
                return False
    return True
