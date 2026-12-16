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
    # 01 · Solutions

    Answers to the exercises of `notebooks/01_one_table_three_engines.py`. Each answer checks
    itself: run this file as a script (`uv run python notebooks/solutions/...`) and a failed
    check raises. It writes its own table, `lakehouse.solutions01.three_engines`, the way
    notebook 01 writes its own.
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

    def trino(sql: str):
        return engines.from_trino(trino_conn, sql)

    THREE = "lakehouse.solutions01.three_engines"
    spark.sql("CREATE DATABASE IF NOT EXISTS lakehouse.solutions01")
    spark.sql(f"DROP TABLE IF EXISTS {THREE} PURGE")
    spark.sql(f"CREATE TABLE {THREE} (id BIGINT, written_by STRING) USING iceberg")
    spark.sql(f"INSERT INTO {THREE} VALUES (1, 'Sail')")
    trino(f"INSERT INTO {THREE} VALUES (2, 'Trino')")
    engines.lakehouse_duckdb(env).execute(f"INSERT INTO {THREE} VALUES (3, 'DuckDB')")
    snapshots = trino(
        'SELECT snapshot_id, summary FROM lakehouse.solutions01."three_engines$snapshots" '
        "ORDER BY committed_at"
    )
    return THREE, ask, engines, env, runners, snapshots, spark, trino


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 01.1 · Time travel on three engines

    The second snapshot is the one Trino's insert made. Each engine names the version its
    own way; all three read it from the same metadata.
    """)


@app.cell
def _(THREE, ask, runners, snapshots):
    _after_trino = snapshots["snapshot_id"][1]
    travel = ask(
        runners,
        {
            "Sail": f"SELECT * FROM {THREE} VERSION AS OF {_after_trino} ORDER BY id",
            "Trino": f"SELECT * FROM {THREE} FOR VERSION AS OF {_after_trino} ORDER BY id",
            "DuckDB": f"SELECT * FROM {THREE} AT (VERSION => {_after_trino}) ORDER BY id",
        },
    )
    assert travel.same()
    assert travel.rows("Trino") == [(1, "Sail"), (2, "Trino")]
    travel.table()
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 01.2 · A schema change by another engine

    Trino adds the column; DuckDB writes a row that uses it; Sail reads the table. The schema
    is the table's, in its metadata, so every engine sees the new column at its next query.
    """)


@app.cell
def _(THREE, ask, engines, env, runners, trino):
    trino(f"ALTER TABLE {THREE} ADD COLUMN note VARCHAR")
    engines.lakehouse_duckdb(env).execute(
        f"INSERT INTO {THREE} VALUES (4, 'DuckDB', 'after the new column')"
    )
    evolved = ask(runners, f"SELECT id, written_by, note FROM {THREE} ORDER BY id")
    assert evolved.same()
    assert [row[2] for row in evolved.rows("Sail")] == [None, None, None, "after the new column"]
    evolved.table()
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    The first three rows read the new column as null. No file was rewritten: their files
    have no `note`, and Iceberg tracks columns by id, so a reader knows the column did not
    exist when those files were written.

    ## 01.3 · Who wrote what

    The guess from the summaries alone: Trino's snapshot is the one with `engine-name`,
    Sail's the one with a `spark.` key, DuckDB's the one with neither. `"$entries"` then gives
    each snapshot's data files, and each engine names its files in its own way.
    """)


@app.cell
def _(snapshots, trino):
    def guess(summary: dict) -> str:
        if summary.get("engine-name") == "trino":
            return "Trino"
        if summary.get("spark.insert.num-inserted-rows") is not None:
            return "Sail"
        return "DuckDB"

    _by_summary = {sid: guess(s) for sid, s in snapshots.select("snapshot_id", "summary").rows()}
    _files = trino(
        "SELECT snapshot_id, data_file.file_path AS path "
        'FROM lakehouse.solutions01."three_engines$entries"'
    )
    _first_three = snapshots["snapshot_id"][:3].to_list()
    _names = {sid: path.rsplit("/", 1)[1] for sid, path in _files.rows() if sid in _first_three}

    def by_file_name(name: str) -> str:
        if name.startswith("part-"):
            return "Sail"  # Spark's part-<uuid>-<task> naming
        if name[:8].isdigit() and "_" in name[:20]:
            return "Trino"  # starts with the query id, 20261216_...
        return "DuckDB"  # a bare uuid

    checked = [(_by_summary[sid], by_file_name(_names[sid]), _names[sid]) for sid in _first_three]
    assert [(s, f) for s, f, _ in checked] == [
        ("Sail", "Sail"),
        ("Trino", "Trino"),
        ("DuckDB", "DuckDB"),
    ]
    checked
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    The summaries and the file names agree. Neither is part of the Iceberg spec: they are
    each engine's habit, enough to find a culprit on a laptop, not an audit trail. A record
    of who wrote what that must hold belongs in the data: a column the writer fills.
    """)


if __name__ == "__main__":
    app.run()
