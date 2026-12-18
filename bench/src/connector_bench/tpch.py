"""TPC-H as DuckDB's `tpch` extension generates it."""

import duckdb


def schema_name(scale_factor: float) -> str:
    """The Data Source schema that holds the data of one scale factor, such as `tpch_sf0_1`."""
    return "tpch_sf" + f"{scale_factor:g}".replace(".", "_")


def generate(con: duckdb.DuckDBPyConnection, scale_factor: float) -> list[str]:
    """Generates the TPC-H tables in the connection's default schema and returns their names."""
    con.execute("INSTALL tpch")
    con.execute("LOAD tpch")
    con.execute("CALL dbgen(sf = ?)", [scale_factor])
    return [name for (name,) in con.execute("SHOW TABLES").fetchall()]


def queries() -> list[tuple[str, str]]:
    """The 22 TPC-H queries as (name, text), named `q01` to `q22`.

    Their table names are unqualified, so they read the tables of the schema in use.
    """
    with duckdb.connect() as con:
        con.execute("INSTALL tpch")
        con.execute("LOAD tpch")
        rows = con.execute(
            "SELECT query_nr, query FROM tpch_queries() ORDER BY query_nr"
        ).fetchall()
    return [(f"q{number:02d}", text) for number, text in rows]
