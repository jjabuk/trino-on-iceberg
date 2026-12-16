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
    # The same question, three answers

    *trino-on-iceberg · Trino, PySpark on Sail, DuckDB, Apache Iceberg*

    Notebook 01 showed that Sail, Trino and DuckDB read the same Iceberg tables, the same
    snapshot, the same rows. This one asks them the same business questions about the shop,
    in the same SQL text, and compares the answers exactly: value for value, with the types
    each engine gives its result. The data is shared; the SQL on top of it is not quite.
    Each claim below is an `assert`.

    **What it shows**

    1. **Questions all three answer the same way:** page views per day, revenue per category.
    2. **Integer division:** the share of visitors who order is 0 on Trino.
    3. **The average of a decimal:** three types, three values.
    4. **Doubles:** the same average in floating point, different in the last digits.
    5. **Dialects:** an alias in `GROUP BY`, and a median that one engine does not have.
    6. **The session's time zone:** two engines follow it, one does not.

    *Run it yourself:* `make up`, `make data`, `make load`, then `make nb`.
    """)


@app.cell
def _():
    from trino_on_iceberg import engines
    from trino_on_iceberg.compare import ask
    from trino_on_iceberg.env import stack_env

    env = stack_env()
    spark = engines.sail(env)
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    trino_conn = engines.trino_connection(env)
    runners = engines.runners(spark, trino_conn, env)

    def three(sql):
        """The same question on Sail, Trino and DuckDB: one text, or one per engine."""
        return ask(runners, sql)

    return engines, env, spark, three, trino_conn


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 1 · Questions all three answer the same way

    Page views of humans per day, and revenue per category. Counts, a `CAST` to `DATE`, a
    join and a sum of decimals: every engine gets every row the same, to the cent.
    """)


@app.cell
def _(three):
    per_day = three("""
        SELECT CAST(occurred_at AS DATE) AS day, count(*) AS page_views
        FROM lakehouse.shop.events
        WHERE event_type = 'page_view' AND NOT is_bot
        GROUP BY CAST(occurred_at AS DATE)
        ORDER BY day
    """)
    per_category = three("""
        SELECT p.category, sum(i.quantity * i.unit_price) AS revenue
        FROM lakehouse.shop.order_items AS i
        JOIN lakehouse.shop.products AS p ON i.product_id = p.product_id
        GROUP BY p.category
        ORDER BY revenue DESC
    """)
    assert per_day.same() and len(per_day.rows("Trino")) == 16
    assert per_category.same()
    assert per_category.rows("Trino")[0] == ("sports", per_category.rows("Sail")[0][1])
    per_category.table()
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    The types of `revenue` even agree: `decimal(38,2)`, the widest decimal, for the sum of a
    product of decimals.

    ## 2 · Integer division

    The share of visitors who placed an order: orders over distinct cookies, both counts.
    """)


@app.cell
def _(three):
    conversion = three("""
        SELECT count(DISTINCT o.order_id) / count(DISTINCT e.cookie_id) AS orders_per_visitor
        FROM lakehouse.shop.events AS e
        LEFT JOIN lakehouse.shop.orders AS o ON e.cookie_id = o.cookie_id
        WHERE NOT e.is_bot
    """)
    assert conversion.same("Sail", "DuckDB")
    assert 0.29 < conversion.rows("Sail")[0][0] < 0.30
    assert conversion.rows("Trino") == [(0,)]
    assert [a.types[0] for a in conversion.by_engine.values()] == ["double", "bigint", "DOUBLE"]
    conversion.table()
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    Trino divides a `bigint` by a `bigint` and returns a `bigint`, as the SQL standard and
    most databases do: 811 orders over 2,736 visitors is 0. Spark and DuckDB return a
    `double` for `/`, whatever the operands. Trino raises no warning, and a dashboard would
    show a conversion rate of 0%.

    A `CAST` of one operand to `DOUBLE` gives the same answer on all three:
    """)


@app.cell
def _(three):
    conversion_fixed = three("""
        SELECT CAST(count(DISTINCT o.order_id) AS DOUBLE) / count(DISTINCT e.cookie_id)
            AS orders_per_visitor
        FROM lakehouse.shop.events AS e
        LEFT JOIN lakehouse.shop.orders AS o ON e.cookie_id = o.cookie_id
        WHERE NOT e.is_bot
    """)
    assert conversion_fixed.same()
    conversion_fixed.table()
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 3 · The average of a decimal

    The average order, from `order_total DECIMAL(18,2)`.
    """)


@app.cell
def _(three):
    average = three("SELECT avg(order_total) AS avg_order FROM lakehouse.shop.orders")
    _values = {e: a.rows[0][0] for e, a in average.by_engine.items()}
    _types = {e: a.types[0] for e, a in average.by_engine.items()}
    assert str(_values["Sail"]) == "54.492885" and _types["Sail"] == "decimal(22,6)"
    assert str(_values["Trino"]) == "54.49" and _types["Trino"] == "decimal(18,2)"
    assert _types["DuckDB"] == "DOUBLE"
    assert not average.same()
    average.table()
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    Each engine is right by its own rules, and the rules differ. Trino returns the average of
    a `decimal(18,2)` as a `decimal(18,2)`: rounded to the cent. Spark widens it to six
    decimal places. DuckDB returns a `double`. A test that compares the engines with a
    tolerance of a cent passes and hides it; an average of rates (a discount, a share)
    loses its meaning at two decimal places.

    ## 4 · Doubles

    Averaging a `double` instead gives every engine the same type, and nearly the same
    value.
    """)


@app.cell
def _(three):
    as_double = three(
        "SELECT avg(CAST(order_total AS DOUBLE)) AS avg_order FROM lakehouse.shop.orders"
    )
    _values = sorted({a.rows[0][0] for a in as_double.by_engine.values()})
    assert len(_values) > 1  # not the same to the last bit
    assert _values[-1] - _values[0] < 1e-12

    rounded = three("""
        SELECT CAST(avg(CAST(order_total AS DOUBLE)) AS DECIMAL(18,6)) AS avg_order
        FROM lakehouse.shop.orders
    """)
    assert rounded.same()
    as_double.table()
    return (rounded,)


@app.cell(hide_code=True)
def _(mo, rounded):
    mo.md(rf"""
    The last digits differ: each engine adds the 811 values in its own order, in parallel,
    and floating-point addition depends on the order. Nothing is wrong, and an exact
    comparison of doubles still fails.

    What works is to say what the *result* should be: average a `double`, then cast the
    average to the decimal you want. All three return `{rounded.rows("Trino")[0][0]}`.

    ## 5 · Dialects

    Two texts that run on Spark and DuckDB, and not on Trino.
    """)


@app.cell
def _(three):
    by_alias = three("""
        SELECT CAST(occurred_at AS DATE) AS day, count(*) AS events
        FROM lakehouse.shop.events GROUP BY day ORDER BY day
    """)
    median = three("SELECT median(order_total) AS median_order FROM lakehouse.shop.orders")
    assert by_alias.same("Sail", "DuckDB")
    assert by_alias.by_engine["Trino"].error.endswith("Column 'day' cannot be resolved")
    # The same median, in two types: a double on Sail, the column's decimal on DuckDB.
    assert float(median.rows("Sail")[0][0]) == float(median.rows("DuckDB")[0][0]) == 33.23
    assert [median.by_engine[e].types for e in ("Sail", "DuckDB")] == [
        ["double"],
        ["DECIMAL(18,2)"],
    ]
    assert median.by_engine["Trino"].error.endswith("Function 'median' not registered")
    by_alias.table().vstack(median.table())
    return


@app.cell
def _(engines, trino_conn):
    _sql = "SELECT approx_percentile(order_total, 0.5) AS m FROM lakehouse.shop.orders"
    estimates = [engines.from_trino(trino_conn, _sql).item() for _ in range(5)]
    assert len(set(estimates)) > 1  # not the same answer twice
    assert all(abs(m - 33.23) < 1.5 for m in estimates)
    print(f"approx_percentile(order_total, 0.5), five runs: {estimates} (exact: 33.23)")
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    - **An alias in `GROUP BY`.** Spark and DuckDB let `GROUP BY day` name a column of the
      `SELECT` list. Trino follows the SQL standard, where `GROUP BY` sees only the columns of
      the tables: the expression has to be repeated, as in section 1.
    - **A median.** Spark returns it as a `double`, DuckDB in the column's own type. Trino has
      no exact median, only `approx_percentile`, which estimates from a sketch: within
      about one of 33.23 on 811 orders, and different on every run. A median in Trino is an
      estimate unless it is written by hand (the second exercise).

    ## 6 · The session's time zone

    `occurred_at` is an instant (notebook 01). Turning it into a date needs a time zone, and
    each engine takes it from the session. Here every session is set to Europe/Warsaw, one
    hour ahead of UTC in winter, and the same query counts the page views of the first days.
    """)


@app.cell
def _(engines, env, spark):
    import trino as trino_client

    _sql = """
        SELECT CAST(occurred_at AS DATE) AS day, count(*) AS events
        FROM lakehouse.shop.events GROUP BY CAST(occurred_at AS DATE) ORDER BY day LIMIT 3
    """
    spark.conf.set("spark.sql.session.timeZone", "Europe/Warsaw")
    _sail = engines.from_sail(spark.sql(_sql)).rows()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    _warsaw = trino_client.dbapi.connect(
        host=env["TRINO_HOST"], port=int(env["TRINO_PORT"]), user="trino-on-iceberg",
        timezone="Europe/Warsaw",
    )  # fmt: skip
    _trino = engines.from_trino(_warsaw, _sql).rows()
    _duck = engines.lakehouse_duckdb(env)
    _duck.execute("SET TimeZone = 'Europe/Warsaw'")
    _duckdb = _duck.sql(_sql).fetchall()
    _utc = engines.lakehouse_duckdb(env).sql(_sql).fetchall()

    assert _sail == _duckdb != _utc
    assert _trino == _utc
    import polars as pl

    pl.DataFrame(
        {
            "day": [r[0] for r in _utc],
            "UTC (any engine)": [r[1] for r in _utc],
            "Sail, Warsaw": [r[1] for r in _sail],
            "DuckDB, Warsaw": [r[1] for r in _duckdb],
            "Trino, Warsaw": [r[1] for r in _trino],
        }
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    Sail and DuckDB convert the instant to the session's time zone, then take the date:
    events from 23:00 to midnight UTC move to the next day. Trino's `timestamp with time
    zone` keeps the zone of the value itself, UTC as Iceberg stores it, so the session's
    zone changes nothing. Neither is a bug; the session decides, and a laptop's session is
    in the laptop's zone unless someone sets it.

    Two habits make the answers safe: every session in UTC (this repository sets Sail's and
    DuckDB's, and Trino's server runs in UTC), and a local day written explicitly where one
    is wanted (the third exercise).

    ## What to take away

    | | the same on all three | not the same |
    |---|---|---|
    | the data | the rows, the snapshot, the types of stored columns | |
    | counts, sums, joins | the rows, to the cent | |
    | `/` of two integers | | Trino: an integer |
    | `avg` of a decimal | | three types, three values |
    | `avg` of a double | the type | the last digits |
    | the text of the query | most of it | an alias in `GROUP BY`, `median`, day of week |
    | a timestamp to a date | in a UTC session | in any other session |

    An open table format makes the data portable. The SQL on top is portable once it says
    what it means: the type of each computed result, the expression instead of the alias,
    and the time zone.

    ## Exercises

    The answers, each checked by an `assert`, are in
    `notebooks/solutions/02_same_question_three_answers.py`.

    1. **Revenue per weekday.** `extract(dow FROM occurred_at)` runs on all three engines.
       Does it give the same number for the same day? Write revenue per weekday so that all
       three return the same rows.
    2. **An exact median on Trino.** Write the median of `order_total` with window
       functions (`row_number`, `count`) so that it runs on all three and returns 33.23. Avoid
       a division of integers.
    3. **Page views per day in Warsaw time**, with every session in UTC: the same rows on all
       three engines, with the time zone written in the query.
    """)


if __name__ == "__main__":
    app.run()
