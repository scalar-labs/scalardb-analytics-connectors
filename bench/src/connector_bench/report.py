"""The benchmark's outputs: per-run metrics from DuckDB's profiles, and a Markdown report."""

import csv
import json
from pathlib import Path

import duckdb

from connector_bench.run import QueryOutcome, same_rows

COLUMNS = ["path", "query", "run", "latency", "optimizer"]


def write_times(outcomes: dict[str, dict[str, QueryOutcome]], file: Path) -> None:
    """Writes one CSV row per run with the metrics read from its profile, in seconds.

    - `latency`: the query's wall-clock time.
    - `optimizer`: the time of DuckDB's optimizers; the adapter plans pushdown within them.

    Operator timings are not written: the `postgres` extension reads much of its data outside
    its scan operator's timing, so they do not compare the paths' reading.
    """
    with file.open("w", newline="") as out:
        writer = csv.writer(out)
        writer.writerow(COLUMNS)
        for path, queries in outcomes.items():
            for query, outcome in queries.items():
                for run, profile in enumerate(outcome.profiles, start=1):
                    tree = json.loads(profile.read_text())
                    writer.writerow(
                        [
                            path,
                            query,
                            run,
                            tree["latency"],
                            tree["all_optimizers"],
                        ]
                    )


def write_report(
    outcomes: dict[str, dict[str, QueryOutcome]],
    times: Path,
    file: Path,
    title: str,
    settings: dict[str, str],
) -> None:
    """Writes the Markdown report: settings, per-query times by path, errors, and mismatches.

    A query's time is the median latency of its runs after the first, which loads metadata
    and fills caches, or of its only run. Each path's ratio is to the first path. The
    geometric mean covers the queries that every path ran.
    """
    paths = list(outcomes)
    base = paths[0]
    with duckdb.connect() as con:
        con.execute("CREATE TABLE runs AS SELECT * FROM read_csv(?, header = true)", [str(times)])
        con.execute(
            """
            CREATE TABLE medians AS
            SELECT path, query,
                   median(latency) FILTER (WHERE run > 1 OR runs = 1) AS latency,
                   any_value(latency) FILTER (WHERE run = 1) AS first_latency,
                   median(optimizer) FILTER (WHERE run > 1 OR runs = 1) AS optimizer
            FROM (SELECT *, count(*) OVER (PARTITION BY path, query) AS runs FROM runs)
            GROUP BY path, query
            """
        )
        medians = {
            (path, query): (latency, first, optimizer)
            for path, query, latency, first, optimizer in con.execute(
                "SELECT path, query, latency, first_latency, optimizer FROM medians"
            ).fetchall()
        }
        complete = [
            query
            for (query,) in con.execute(
                "SELECT query FROM medians GROUP BY query HAVING count(*) = ? ORDER BY query",
                [len(paths)],
            ).fetchall()
        ]
        geomeans = dict(
            con.execute(
                "SELECT path, exp(avg(ln(latency))) FROM medians "
                "WHERE query IN (SELECT unnest(?)) GROUP BY path",
                [complete],
            ).fetchall()
        )

    queries = sorted({query for by_query in outcomes.values() for query in by_query})
    lines = [f"# {title}", ""]
    lines += [f"- {key}: {value}" for key, value in settings.items()]
    lines += [
        "",
        "Times are in milliseconds: the median latency of the runs after the first, which loads",
        f"metadata and fills caches. Ratios are to `{base}`.",
        "",
        "## Latency",
        "",
    ]
    header = ["query"] + [f"`{p}`" for p in paths] + [f"`{p}` ratio" for p in paths[1:]]
    lines += [_row(header), _row(["---"] * len(header))]
    for query in queries:
        times_ = [medians.get((p, query), (None, None, None))[0] for p in paths]
        ratios = [_ratio(t, times_[0]) for t in times_[1:]]
        lines.append(_row([query] + [_ms(t) for t in times_] + ratios))
    means = [geomeans.get(p) for p in paths]
    lines.append(
        _row(
            [f"geometric mean ({len(complete)} queries)"]
            + [_ms(m) for m in means]
            + [_ratio(m, means[0]) for m in means[1:]]
        )
    )

    lines += ["", "## First run", "", _row(["query"] + [f"`{p}`" for p in paths])]
    lines.append(_row(["---"] * (len(paths) + 1)))
    for query in queries:
        lines.append(
            _row([query] + [_ms(medians.get((p, query), (None, None, None))[1]) for p in paths])
        )

    lines += [
        "",
        "## Optimizer time",
        "",
        "The time of DuckDB's optimizers, which include the adapter's pushdown planning.",
        "",
        _row(["query"] + [f"`{p}`" for p in paths]),
        _row(["---"] * (len(paths) + 1)),
    ]
    for query in queries:
        lines.append(
            _row([query] + [_ms(medians.get((p, query), (None, None, None))[2]) for p in paths])
        )

    errors = [
        (path, query, outcome.error)
        for path, by_query in outcomes.items()
        for query, outcome in by_query.items()
        if outcome.error
    ]
    lines += ["", "## Errors", ""]
    lines += [f"- `{path}` {query}: {error}" for path, query, error in errors] or ["None."]

    mismatches = [
        (path, query)
        for path in paths[1:]
        for query in queries
        if (rows := outcomes[path].get(query, QueryOutcome()).rows) is not None
        and (base_rows := outcomes[base].get(query, QueryOutcome()).rows) is not None
        and not same_rows(rows, base_rows)
    ]
    lines += ["", f"## Results that differ from `{base}`", ""]
    lines += [f"- `{path}` {query}" for path, query in mismatches] or ["None."]
    file.write_text("\n".join(lines) + "\n")


def _row(cells: list[str]) -> str:
    return "| " + " | ".join(cells) + " |"


def _ms(seconds: float | None) -> str:
    return "-" if seconds is None else f"{seconds * 1000:.1f}"


def _ratio(value: float | None, base: float | None) -> str:
    return "-" if value is None or not base else f"{value / base:.2f}x"
