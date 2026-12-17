"""The `connector-bench` command."""

import argparse
import platform
from datetime import UTC, datetime
from pathlib import Path

import duckdb

from connector_bench import report, tpch
from connector_bench.postgresql import IMAGE, Server
from connector_bench.run import run_path


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run TPC-H against PostgreSQL through the DuckDB adapter and through "
        "DuckDB's postgres extension, and report the times DuckDB's profiler measures."
    )
    parser.add_argument(
        "--extension", required=True, type=Path, help="the built DuckDB adapter extension file"
    )
    parser.add_argument("--sf", type=float, default=1.0, help="TPC-H scale factor (default 1)")
    parser.add_argument(
        "--runs", type=int, default=5, help="runs of each query on each path (default 5)"
    )
    parser.add_argument(
        "--output",
        type=Path,
        help="the directory to write into (default target/bench/<workload>-<time>)",
    )
    args = parser.parse_args()

    started = datetime.now(UTC)
    output = args.output or Path("target/bench") / (
        f"tpch-postgresql-sf{args.sf:g}-{started:%Y%m%dT%H%M%SZ}"
    )
    output.mkdir(parents=True, exist_ok=True)

    server = Server.start()
    print(f"loading TPC-H SF {args.sf:g} into PostgreSQL", flush=True)
    schema = server.load_tpch(args.sf)
    queries = tpch.queries()
    outcomes = {
        path.name: run_path(path, schema, queries, args.runs, output / "profiles")
        for path in server.read_paths(str(args.extension.resolve()))
    }

    times = output / "times.csv"
    report.write_times(outcomes, times)
    with duckdb.connect() as con:
        threads = con.execute("SELECT current_setting('threads')").fetchone()[0]
    report.write_report(
        outcomes,
        times,
        output / "report.md",
        title=f"TPC-H SF {args.sf:g} on PostgreSQL",
        settings={
            "Started": f"{started:%Y-%m-%d %H:%M:%S} UTC",
            "Runs per query": str(args.runs),
            "DuckDB": f"{duckdb.__version__}, {threads} threads",
            "PostgreSQL": f"{IMAGE} in Docker, default settings",
            "Machine": f"{platform.system()} {platform.machine()}, {platform.processor()}",
        },
    )
    print(f"wrote {output / 'report.md'}")
