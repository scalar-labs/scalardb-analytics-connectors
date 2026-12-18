"""A PostgreSQL server in Docker, the TPC-H data loaded into it, and the ways DuckDB reads it."""

import subprocess
import time
from dataclasses import dataclass

import duckdb

from connector_bench import tpch
from connector_bench.run import ReadPath

IMAGE = "postgres:18"
CONTAINER = "scalardb-analytics-bench-postgresql"
PASSWORD = "connector-bench-secret"


@dataclass
class Server:
    """The benchmark's PostgreSQL server, reached on 127.0.0.1 at `port`."""

    port: int

    @classmethod
    def start(cls) -> "Server":
        """Starts the container, creating it on first use, and waits until it accepts queries.

        The container is kept afterwards, so its loaded data serves later runs.
        """
        if _docker("inspect", "-f", "{{.State.Running}}", CONTAINER, check=False) != "true":
            if _docker("start", CONTAINER, check=False) is None:
                _docker(
                    "run", "-d", "--name", CONTAINER, "-e", f"POSTGRES_PASSWORD={PASSWORD}",
                    "-p", "127.0.0.1::5432", IMAGE,
                )  # fmt: skip
        port = _docker("port", CONTAINER, "5432/tcp").splitlines()[0].rsplit(":", 1)[1]
        server = cls(int(port))
        deadline = time.monotonic() + 60
        while server.psql("SELECT 1", check=False) is None:
            if time.monotonic() > deadline:
                raise RuntimeError("PostgreSQL did not become ready")
            time.sleep(0.25)
        return server

    def psql(self, sql: str, check: bool = True) -> str | None:
        """Runs SQL with psql inside the container and returns its unaligned output."""
        return _docker(
            "exec", CONTAINER, "psql", "-h", "127.0.0.1", "-U", "postgres",
            "-v", "ON_ERROR_STOP=1", "-qAt", "-c", sql, check=check,
        )  # fmt: skip

    def load_tpch(self, scale_factor: float) -> str:
        """Loads TPC-H at the scale factor unless it is already loaded, and returns its schema.

        The data goes into a staging schema that is renamed when complete, so an interrupted
        load is never taken for a loaded one. VACUUM ANALYZE fills the page counts that the
        `postgres` extension splits its parallel scans by.
        """
        schema = tpch.schema_name(scale_factor)
        loaded = self.psql(f"SELECT 1 FROM pg_namespace WHERE nspname = '{schema}'")
        if loaded:
            return schema
        staging = f"{schema}_loading"
        self.psql(f"DROP SCHEMA IF EXISTS {staging} CASCADE")
        with duckdb.connect() as con:
            tables = tpch.generate(con, scale_factor)
            con.execute("INSTALL postgres")
            con.execute(f"ATTACH '{self.libpq()}' AS pg (TYPE postgres)")
            con.execute(f"CREATE SCHEMA pg.{staging}")
            for table in tables:
                con.execute(f"CREATE TABLE pg.{staging}.{table} AS SELECT * FROM {table}")
        self.psql(f"ALTER SCHEMA {staging} RENAME TO {schema}")
        self.psql("VACUUM ANALYZE")
        return schema

    def libpq(self) -> str:
        """The libpq connection string of the server."""
        return (
            f"host=127.0.0.1 port={self.port} dbname=postgres user=postgres "
            f"password={PASSWORD} sslmode=disable"
        )

    def read_paths(self, extension: str) -> list[ReadPath]:
        """The ways DuckDB reads the server, each attaching it as the catalog `source`.

        `postgres` is DuckDB's extension as configured by default, which splits a table scan
        into parallel ranges of pages; `postgres-serial` turns that off, reading each scan in
        one stream as the adapter does; `adapter` reads through the connectors.
        """
        postgres = f"ATTACH '{self.libpq()}' AS source (TYPE postgres, READ_ONLY)"
        return [
            ReadPath("postgres", ["INSTALL postgres", "LOAD postgres", postgres]),
            ReadPath(
                "postgres-serial",
                ["INSTALL postgres", "LOAD postgres", "SET pg_use_ctid_scan = false", postgres],
            ),
            ReadPath(
                "adapter",
                [
                    f"LOAD '{extension}'",
                    "ATTACH 'postgresql' AS source (TYPE scalardb_analytics_connectors, "
                    f"host '127.0.0.1', port {self.port}, database 'postgres', user 'postgres', "
                    f"password '{PASSWORD}', sslmode 'disable')",
                ],
            ),
        ]


def _docker(*args: str, check: bool = True) -> str | None:
    """Runs a docker command and returns its trimmed output, or None when it fails unchecked."""
    result = subprocess.run(["docker", *args], capture_output=True, text=True)
    if result.returncode != 0:
        if check:
            raise RuntimeError(f"docker {args[0]} failed: {result.stderr.strip()}")
        return None
    return result.stdout.strip()
