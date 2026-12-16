import marimo

__generated_with = "0.26.1"
app = marimo.App(width="medium")


@app.cell(hide_code=True)
def _():
    import marimo as mo

    return (mo,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # 02 · Solutions

    Answers to the exercises of `notebooks/02_same_question_three_answers.py`. Each answer
    checks itself: run this file as a script (`uv run python notebooks/solutions/...`) and a
    failed check raises.
    """)


@app.cell
def _():
    from trino_on_iceberg import engines
    from trino_on_iceberg.compare import ask
    from trino_on_iceberg.env import stack_env

    env = stack_env()
    spark = engines.sail(env)
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    runners = engines.runners(spark, engines.trino_connection(env), env)

    def three(sql):
        return ask(runners, sql)

    return spark, three


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 02.1 · Revenue per weekday

    First the question the exercise asks: does `extract(dow ...)` give the same number for
    the same day? A Sunday and a Monday:
    """)


@app.cell
def _(three):
    dow = three("""
        SELECT extract(dow FROM DATE '2026-02-01') AS sunday,
               extract(dow FROM DATE '2026-02-02') AS monday
    """)
    assert dow.rows("Sail") == [(1, 2)]  # Sunday is 1, Saturday 7
    assert dow.rows("Trino") == [(7, 1)]  # ISO: Monday is 1, Sunday 7
    assert dow.rows("DuckDB") == [(0, 1)]  # Sunday is 0, Saturday 6
    dow.table()
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    Three numberings for one function name, and no error anywhere. A `CASE` per engine
    would work and would have to be kept in three places. The usual answer is a calendar
    table: the day of the week is computed once, by one engine, stored, and every engine
    joins to it. Sail writes it here, for 2026.
    """)


@app.cell
def _(spark, three):
    spark.sql("CREATE DATABASE IF NOT EXISTS lakehouse.solutions02")
    spark.sql("DROP TABLE IF EXISTS lakehouse.solutions02.calendar PURGE")
    spark.sql("""
        CREATE TABLE lakehouse.solutions02.calendar
            (day DATE, iso_day_of_week INT, day_name STRING) USING iceberg
    """)
    # Sail's dow: Sunday 1 ... Saturday 7, turned into ISO: Monday 1 ... Sunday 7.
    spark.sql("""
        INSERT INTO lakehouse.solutions02.calendar
        SELECT day, CAST((extract(dow FROM day) + 5) % 7 + 1 AS INT), date_format(day, 'EEEE')
        FROM (SELECT explode(sequence(DATE '2026-01-01', DATE '2026-12-31')) AS day)
    """)
    per_weekday = three("""
        SELECT cal.iso_day_of_week, cal.day_name, count(*) AS orders, sum(o.order_total) AS revenue
        FROM lakehouse.shop.orders AS o
        JOIN lakehouse.solutions02.calendar AS cal ON CAST(o.created_at AS DATE) = cal.day
        GROUP BY cal.iso_day_of_week, cal.day_name
        ORDER BY cal.iso_day_of_week
    """)
    assert per_weekday.same()
    assert [r[1] for r in per_weekday.rows("Trino")][0::6] == ["Monday", "Sunday"]
    assert sum(r[2] for r in per_weekday.rows("Trino")) == 811
    per_weekday.rows("Trino")
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 02.2 · An exact median on Trino

    Rank the orders and count them, then average the one or two in the middle. "In the
    middle" without a division: `2 * rn` is `n + 1` for the middle row of an odd count, and
    `n` or `n + 2` for the two middle rows of an even one. The average is of a `double`, cast
    to the column's type, so all three engines return the same value as the same type
    (notebook 02, sections 3 and 4).
    """)


@app.cell
def _(three):
    median = three("""
        WITH ranked AS (
            SELECT order_total,
                   row_number() OVER (ORDER BY order_total) AS rn,
                   count(*) OVER () AS n
            FROM lakehouse.shop.orders
        )
        SELECT CAST(avg(CAST(order_total AS DOUBLE)) AS DECIMAL(18,2)) AS median_order
        FROM ranked
        WHERE 2 * rn IN (n, n + 1, n + 2)
    """)
    assert median.same()
    assert str(median.rows("Trino")[0][0]) == "33.23"
    median.table()
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    Written with `(n + 1) / 2`, the same query would find the middle row on Trino, and on
    Spark and DuckDB compare `rn` with 406.0 for 811 orders: right by chance for an odd
    count, wrong for an even one, where `(n + 1) / 2` is a fraction no row number equals.

    ## 02.3 · Page views per day in Warsaw time

    Every session in UTC, and the time zone in the query. Trino and DuckDB share the text:
    `AT TIME ZONE` turns the instant into Warsaw's time (a `timestamp with time zone` on
    Trino, a plain `timestamp` on DuckDB), and the date is taken from that. Spark has no
    `AT TIME ZONE`; `from_utc_timestamp` does the same.
    """)


@app.cell
def _(spark, three):
    _trino_and_duckdb = """
        SELECT CAST(occurred_at AT TIME ZONE 'Europe/Warsaw' AS DATE) AS day,
               count(*) AS page_views
        FROM lakehouse.shop.events
        WHERE event_type = 'page_view' AND NOT is_bot
        GROUP BY 1 ORDER BY 1
    """
    in_warsaw = three(
        {
            "Sail": """
                SELECT CAST(from_utc_timestamp(occurred_at, 'Europe/Warsaw') AS DATE) AS day,
                       count(*) AS page_views
                FROM lakehouse.shop.events
                WHERE event_type = 'page_view' AND NOT is_bot
                GROUP BY 1 ORDER BY 1
            """,
            "Trino": _trino_and_duckdb,
            "DuckDB": _trino_and_duckdb,
        }
    )
    assert in_warsaw.same()

    # The same as a Sail session set to Warsaw (notebook 02, section 6).
    spark.conf.set("spark.sql.session.timeZone", "Europe/Warsaw")
    _session = (
        spark.sql("""
        SELECT CAST(occurred_at AS DATE) AS day, count(*) AS page_views
        FROM lakehouse.shop.events WHERE event_type = 'page_view' AND NOT is_bot
        GROUP BY 1 ORDER BY 1
    """)
        .toArrow()
        .to_pylist()
    )
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    assert [tuple(r.values()) for r in _session] == in_warsaw.rows("Trino")
    in_warsaw.table()
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    The explicit query gives what a Warsaw session gives, and it gives it on every engine
    and in every session. `GROUP BY 1` (a position) runs on all three, where an alias does
    not.
    """)


if __name__ == "__main__":
    app.run()
