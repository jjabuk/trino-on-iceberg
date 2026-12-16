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
    # One Iceberg table, three engines

    *trino-on-iceberg · Trino, PySpark on Sail, DuckDB, Apache Iceberg, Apache Polaris, Garage*

    An open table format promises that data written once, in open files, can be read and
    written by any engine that speaks the format: no copy, no export, no engine that owns the
    table. Here PySpark on [Sail](https://github.com/lakehq/sail) wrote two weeks of a web
    shop as Iceberg tables (`make load`), registered in Apache Polaris with their files in
    Garage. This notebook adds Trino and DuckDB to the same tables and checks the promise.
    Each claim below is an `assert`.

    **What it shows**

    1. **One file connects Trino:** a catalog file of a dozen lines, and Trino sees the same
       schema and tables under the same names.
    2. **The same version, not a copy:** all three engines report the same current snapshot
       and the same rows.
    3. **One type, three names:** Iceberg's types as each engine spells them.
    4. **Every engine can write:** Sail, Trino and DuckDB each insert a row into one table,
       and each sees all three. Each write is a snapshot, signed differently.

    *Run it yourself:* `make up`, `make data`, `make load`, then `make nb`.
    """)


@app.cell
def _():
    import polars as pl

    from trino_on_iceberg import engines
    from trino_on_iceberg.env import ROOT, stack_env

    env = stack_env()
    spark = engines.sail(env)
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    trino_conn = engines.trino_connection(env)

    def sail(sql: str) -> pl.DataFrame:
        return engines.from_sail(spark.sql(sql))

    def trino(sql: str) -> pl.DataFrame:
        return engines.from_trino(trino_conn, sql)

    def duck(sql: str) -> pl.DataFrame:
        # A new connection per query: it lists the catalog afresh, so it sees tables the
        # other engines created after an earlier connection attached it.
        return engines.lakehouse_duckdb(env).sql(sql).pl()

    return ROOT, duck, engines, env, pl, sail, spark, trino


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 1 · One file connects Trino

    Trino learns about catalogs from properties files. This is the whole of it: the Iceberg
    connector, Polaris as the REST catalog, Garage as the S3 store. The `${ENV:...}` values
    come from the container's environment: the same S3 key and Polaris principal Sail and
    DuckDB use. Garage has no STS, so Polaris hands out no credentials and every engine signs
    with the stack's key.
    """)


@app.cell
def _(ROOT, mo):
    _file = ROOT / "infra" / "trino" / "catalog" / "lakehouse.properties"
    _settings = [
        line for line in _file.read_text().splitlines() if line and not line.startswith("#")
    ]
    assert _settings[0] == "connector.name=iceberg"
    assert len(_settings) == 14
    mo.plain_text("\n".join(_settings))
    return


@app.cell
def _(duck, pl, sail, trino):
    _on_sail = sorted(sail("SHOW TABLES IN lakehouse.shop")["tableName"])
    _on_trino = sorted(trino("SHOW TABLES FROM lakehouse.shop")["Table"])
    _on_duck = sorted(
        duck("""
            SELECT table_name FROM duckdb_tables()
            WHERE database_name = 'lakehouse' AND schema_name = 'shop'
        """)["table_name"]
    )
    assert _on_sail == _on_trino == _on_duck == ["events", "order_items", "orders", "products"]
    pl.DataFrame({"Sail": _on_sail, "Trino": _on_trino, "DuckDB": _on_duck})
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    Nothing was copied or registered again: the names are the ones Sail created.

    ## 2 · The same version, not a copy

    An Iceberg table is a chain of snapshots, and the catalog points at the current one.
    If the engines share the table, they report the same current snapshot. Each one reads it
    from its own view of the table's metadata: `orders.snapshots` on Sail,
    `"orders$snapshots"` on Trino, `iceberg_snapshots(...)` on DuckDB.
    """)


@app.cell
def _(duck, pl, sail, trino):
    _current = {
        "Sail": sail("""
            SELECT snapshot_id FROM lakehouse.shop.orders.snapshots
            ORDER BY committed_at DESC LIMIT 1
        """).item(),
        "Trino": trino("""
            SELECT snapshot_id FROM lakehouse.shop."orders$snapshots"
            ORDER BY committed_at DESC LIMIT 1
        """).item(),
        "DuckDB": duck("""
            SELECT snapshot_id FROM iceberg_snapshots(lakehouse.shop.orders)
            ORDER BY sequence_number DESC LIMIT 1
        """).item(),
    }
    assert len(set(_current.values())) == 1
    pl.DataFrame(
        {"engine": list(_current), "current snapshot of shop.orders": list(_current.values())}
    )
    return


@app.cell
def _(duck, pl, sail, trino):
    _tables = ["events", "orders", "order_items", "products"]
    _count = "SELECT count(*) AS n FROM lakehouse.shop.{}"
    counts = pl.DataFrame(
        {
            "table": _tables,
            "Sail": [sail(_count.format(t)).item() for t in _tables],
            "Trino": [trino(_count.format(t)).item() for t in _tables],
            "DuckDB": [duck(_count.format(t)).item() for t in _tables],
        }
    )
    assert counts["Sail"].to_list() == counts["Trino"].to_list() == counts["DuckDB"].to_list()
    assert counts["Sail"].to_list() == [123_329, 811, 836, 300]
    counts
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 3 · One type, three names

    The table's schema is Iceberg's: `timestamptz`, `decimal(18, 2)`, `long`. Each engine
    maps it to its own types, and spells them its own way.
    """)


@app.cell
def _(duck, pl, spark, trino):
    _columns = ["occurred_at", "arrived_on", "user_id", "is_bot"]
    _sail = {f.name: f.dataType.simpleString() for f in spark.table("lakehouse.shop.events").schema}
    _trino = dict(trino("DESCRIBE lakehouse.shop.events").select("Column", "Type").iter_rows())
    _duck = dict(
        duck("DESCRIBE lakehouse.shop.events").select("column_name", "column_type").iter_rows()
    )
    types = pl.DataFrame(
        {
            "column": _columns,
            "Sail": [_sail[c] for c in _columns],
            "Trino": [_trino[c] for c in _columns],
            "DuckDB": [_duck[c] for c in _columns],
        }
    )
    assert types.row(0) == (
        "occurred_at",
        "timestamp",
        "timestamp(6) with time zone",
        "TIMESTAMP WITH TIME ZONE",
    )
    types
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    The same column, `timestamptz` in Iceberg: an instant, stored in UTC. Trino and DuckDB
    say so in the type's name. Spark's `timestamp` means the same thing, an instant shown in
    the session's time zone, without saying it. That difference in names becomes a
    difference in answers in notebook 02.

    ## 4 · Every engine can write

    Reading a shared table is the easy half. A table of this notebook,
    `lakehouse.nb01.three_engines`: Sail creates it and inserts row 1, Trino inserts row 2,
    DuckDB inserts row 3. Each insert is a commit through Polaris: write new files, then move
    the catalog's pointer to a new snapshot, which succeeds only if nobody moved it
    meanwhile. That is what lets several engines write to one table without a server that
    owns it.
    """)


@app.cell
def _(duck, engines, env, sail, spark, trino):
    THREE = "lakehouse.nb01.three_engines"
    spark.sql("CREATE DATABASE IF NOT EXISTS lakehouse.nb01")
    spark.sql(f"DROP TABLE IF EXISTS {THREE} PURGE")
    spark.sql(f"CREATE TABLE {THREE} (id BIGINT, written_by STRING) USING iceberg")
    spark.sql(f"INSERT INTO {THREE} VALUES (1, 'Sail')")
    trino(f"INSERT INTO {THREE} VALUES (2, 'Trino')")
    engines.lakehouse_duckdb(env).execute(f"INSERT INTO {THREE} VALUES (3, 'DuckDB')")

    _expected = [(1, "Sail"), (2, "Trino"), (3, "DuckDB")]
    _read = f"SELECT * FROM {THREE} ORDER BY id"
    assert sail(_read).rows() == trino(_read).rows() == duck(_read).rows() == _expected
    print("Sail, Trino and DuckDB each read:", _expected)
    return (THREE,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    Each commit left a snapshot. Its summary is free-form, and each engine writes what it
    wants there.
    """)


@app.cell
def _(THREE, pl, trino):
    _snapshots = trino("""
        SELECT operation, summary FROM lakehouse.nb01."three_engines$snapshots"
        ORDER BY committed_at
    """)
    signatures = pl.DataFrame(
        [
            {
                "written by": who,
                "added-records": s["added-records"],
                "engine-name": s["engine-name"],
                "keys of its own": ", ".join(
                    k for k, v in s.items() if v is not None and k.startswith(("spark.", "trino_"))
                ),
            }
            for who, s in zip(["Sail", "Trino", "DuckDB"], _snapshots["summary"], strict=True)
        ]
    )
    assert _snapshots["operation"].to_list() == ["append"] * 3
    assert signatures["engine-name"].to_list() == [None, "trino", None]
    assert signatures["keys of its own"].to_list() == [
        "spark.insert.num-inserted-rows",
        "trino_query_id, trino_user",
        "",
    ]
    _files = trino('SELECT file_path FROM lakehouse.nb01."three_engines$files"')["file_path"]
    assert _files.str.contains("/nb01/three_engines/data/").all() and _files.len() == 3
    assert THREE.endswith("three_engines")
    signatures
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    Trino names itself, the user and the query; Sail leaves a Spark-style row count;
    DuckDB leaves only the counts the Iceberg spec asks for. The data files sit in one
    folder, each engine with its own naming scheme.

    The table itself enforces nothing between them. Three engines can each add a column of a
    different type, or compact the table at the same time; one of the commits then fails and
    has to be retried. In practice each table has one engine that writes it (here Sail, for
    the shop's tables), and the others read.

    ## Exercises

    The answers, each checked by an `assert`, are in
    `notebooks/solutions/01_one_table_three_engines.py`.

    1. **Time travel on three engines.** Read `three_engines` as it was after Trino's
       insert, on each engine: `VERSION AS OF` on Sail, `FOR VERSION AS OF` on Trino,
       `AT (VERSION => ...)` on DuckDB. Do they return the same two rows?
    2. **A schema change by another engine.** Add a column `note VARCHAR` to `three_engines`
       on Trino, insert a row with a note from DuckDB, and read the table on Sail. What do
       the first three rows hold in the new column?
    3. **Who wrote what.** From the snapshots of `three_engines`, find the snapshot each
       engine wrote by its summary alone, and check the guess against the file names in
       `"three_engines$files"`.

    ## What next

    Notebook 02 asks the three engines the same business questions about the shop, and
    compares the answers exactly.
    """)


if __name__ == "__main__":
    app.run()
