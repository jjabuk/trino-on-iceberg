"""The three engines, each as a client on the host, all on the catalog `lakehouse`.

sail    PySpark over Spark Connect, on the Sail server in the stack.
trino   Trino's DB-API client, over HTTP.
duckdb  DuckDB in this process, with the Polaris catalog attached through its iceberg
        extension. It signs S3 requests with the stack's key (Garage has no STS).

A table has the same name on all three: `lakehouse.shop.orders`.
"""

from __future__ import annotations

from collections.abc import Mapping

import duckdb
import polars as pl
import trino
from pyspark.sql import DataFrame, SparkSession

CATALOG = "lakehouse"


def sail(env: Mapping[str, str]) -> SparkSession:
    return SparkSession.builder.remote(
        env.get("SPARK_REMOTE", "sc://localhost:50091")
    ).getOrCreate()


def trino_connection(env: Mapping[str, str], schema: str = "shop") -> trino.dbapi.Connection:
    """A connection with `lakehouse.<schema>` as the default schema. No authentication."""
    return trino.dbapi.connect(
        host=env.get("TRINO_HOST", "localhost"),
        port=int(env.get("TRINO_PORT", "8095")),
        user="trino-on-iceberg",
        catalog=CATALOG,
        schema=schema,
    )


def lakehouse_duckdb(env: Mapping[str, str]) -> duckdb.DuckDBPyConnection:
    """An in-memory DuckDB with the catalog attached as `lakehouse`, read and write."""
    con = duckdb.connect()
    con.execute("INSTALL iceberg; INSTALL httpfs; LOAD iceberg; LOAD httpfs;")
    con.execute("SET TimeZone = 'UTC'")
    con.execute(f"""CREATE SECRET garage (
        TYPE s3, KEY_ID '{env["S3_ACCESS_KEY_ID"]}', SECRET '{env["S3_SECRET_ACCESS_KEY"]}',
        ENDPOINT 'localhost:{env["S3_PORT"]}', URL_STYLE 'path', USE_SSL false,
        REGION '{env["S3_REGION"]}')""")
    con.execute(f"""CREATE SECRET polaris (
        TYPE iceberg, CLIENT_ID '{env["POLARIS_CLIENT_ID"]}',
        CLIENT_SECRET '{env["POLARIS_CLIENT_SECRET"]}',
        OAUTH2_SERVER_URI '{env["POLARIS_URI"]}/v1/oauth/tokens',
        OAUTH2_SCOPE 'PRINCIPAL_ROLE:ALL')""")
    con.execute(f"""ATTACH 'lakehouse' AS {CATALOG} (
        TYPE iceberg, ENDPOINT '{env["POLARIS_URI"]}', SECRET polaris,
        ACCESS_DELEGATION_MODE 'none')""")
    return con


def from_sail(df: DataFrame) -> pl.DataFrame:
    """A Spark result as polars, through Arrow."""
    return pl.from_arrow(df.toArrow())


def from_trino(conn: trino.dbapi.Connection, sql: str) -> pl.DataFrame:
    """One statement on Trino. Values come as Python types (Decimal, date, datetime), like
    `collect()` on Spark; a statement without a result gives an empty frame. Trino takes no
    trailing `;`."""
    cur = conn.cursor()
    cur.execute(sql.strip().rstrip(";"))
    rows = cur.fetchall()
    if cur.description is None:
        return pl.DataFrame()
    names = [d[0] for d in cur.description]
    return pl.DataFrame(rows, schema=names, orient="row", infer_schema_length=None)


def trino_types(conn: trino.dbapi.Connection, sql: str) -> dict[str, str]:
    """The column types Trino gives a query's result, without running it for its rows."""
    cur = conn.cursor()
    cur.execute(f"SELECT * FROM ({sql.strip().rstrip(';')}) LIMIT 0")
    cur.fetchall()
    return {d[0]: d[1] for d in cur.description}


def runners(spark: SparkSession, conn: trino.dbapi.Connection, env: Mapping[str, str]):
    """One function per engine that runs a query and returns its rows and column types,
    as `compare.ask` takes them. Each DuckDB query gets a new connection (see notebook 01)."""
    from trino_on_iceberg.compare import Answer

    def on_sail(sql: str) -> Answer:
        df = spark.sql(sql)
        rows = [tuple(row.values()) for row in df.toArrow().to_pylist()]
        return Answer(rows=rows, types=[f.dataType.simpleString() for f in df.schema])

    def on_trino(sql: str) -> Answer:
        cur = conn.cursor()
        cur.execute(sql.strip().rstrip(";"))
        rows = [tuple(r) for r in cur.fetchall()]
        return Answer(rows=rows, types=[d[1].replace(", ", ",") for d in cur.description])

    def on_duckdb(sql: str) -> Answer:
        rel = lakehouse_duckdb(env).sql(sql)
        return Answer(rows=rel.fetchall(), types=[str(t) for t in rel.types])

    return {"Sail": on_sail, "Trino": on_trino, "DuckDB": on_duckdb}
