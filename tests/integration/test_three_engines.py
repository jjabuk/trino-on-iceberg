"""On the running stack (make up): a table of its own, written and read by all three engines."""

import uuid

import pytest

from trino_on_iceberg import engines
from trino_on_iceberg.compare import ask
from trino_on_iceberg.env import stack_env

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def stack():
    env = stack_env()
    spark = engines.sail(env)
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    conn = engines.trino_connection(env)
    namespace = f"lakehouse.test_{uuid.uuid4().hex[:8]}"
    spark.sql(f"CREATE DATABASE {namespace}")
    yield env, spark, conn, namespace
    for (table,) in engines.from_trino(conn, f"SHOW TABLES FROM {namespace}").rows():
        spark.sql(f"DROP TABLE {namespace}.{table} PURGE")
    spark.sql(f"DROP DATABASE {namespace}")


def test_each_engine_writes_and_all_read(stack):
    env, spark, conn, namespace = stack
    table = f"{namespace}.rows"
    spark.sql(f"CREATE TABLE {table} (id BIGINT, amount DECIMAL(18,2)) USING iceberg")
    spark.sql(f"INSERT INTO {table} VALUES (1, 1.00)")
    engines.from_trino(conn, f"INSERT INTO {table} VALUES (2, 2.00)")
    engines.lakehouse_duckdb(env).execute(f"INSERT INTO {table} VALUES (3, 4.00)")

    read = ask(engines.runners(spark, conn, env), f"SELECT id FROM {table} ORDER BY id")
    assert read.same()
    assert read.rows("Trino") == [(1,), (2,), (3,)]


def test_the_differences_the_notebooks_rely_on(stack):
    env, spark, conn, namespace = stack
    runners = engines.runners(spark, conn, env)
    division = ask(runners, "SELECT CAST(7 AS BIGINT) / CAST(2 AS BIGINT) AS q")
    assert division.rows("Trino") == [(3,)]
    assert division.same("Sail", "DuckDB") and division.rows("Sail") == [(3.5,)]

    average = ask(runners, "SELECT avg(x) FROM (VALUES (CAST(1.00 AS DECIMAL(18,2))), (2.01)) t(x)")
    assert str(average.rows("Trino")[0][0]) == "1.51"  # 1.505, rounded to the column's scale
    assert str(average.rows("Sail")[0][0]) == "1.505000"
