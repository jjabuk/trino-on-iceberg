# trino-on-iceberg

Puts three engines on one set of Iceberg tables and checks what an open table format
promises: PySpark on Sail writes two weeks of a web shop (clicks, orders, order lines,
products), and Trino and DuckDB read and write the same tables through the same Apache
Polaris catalog, with the files in Garage. The notebooks compare the engines exactly, row
for row and type for type: the data is the same on all three, and the SQL on top of it
is not quite. The files come from
[clickstream-gen](https://github.com/jjabuk/clickstream-gen).

Read the notebooks without running anything, run and exported to HTML by `make export`:
[one Iceberg table, three engines](https://jjabuk.github.io/trino-on-iceberg/01_one_table_three_engines.html),
[the same question, three answers](https://jjabuk.github.io/trino-on-iceberg/02_same_question_three_answers.html).

```bash
make up            # Garage, Polaris, Sail and Trino in Docker; the bucket and the catalog
make data          # 2026-01-25..2026-02-07 as daily JSONL files, into data/
make load          # Sail writes lakehouse.shop.events, orders, order_items, products
make nb            # the notebooks: every step, each claim an assert
make sql           # Harlequin, a SQL editor in the terminal, on Trino
```

## The notebooks

1. **`01_one_table_three_engines.py`** connects Trino with one catalog file and checks
   that all three engines see the shared tables.
   - **The same tables:** the same names, the same current snapshot and the same row counts.
   - **One type, three names:** an Iceberg `timestamptz` is `timestamp` on Spark,
     `timestamp(6) with time zone` on Trino and `TIMESTAMP WITH TIME ZONE` on DuckDB.
   - **Three writers:** Sail, Trino and DuckDB each insert a row into one table and each
     reads all three. Each commit is a snapshot, signed in its own way: Trino names itself,
     the user and the query, Sail leaves a Spark row count, DuckDB only the counts.
2. **`02_same_question_three_answers.py`** asks the same business questions in the same SQL
   text and compares the answers exactly.
   - **Agree to the cent:** page views per day and revenue per category.
   - **Integer division:** the share of visitors who order is 0 on Trino, because a
     `bigint` divided by a `bigint` stays a `bigint` there.
   - **The average order:** `avg` of a `decimal(18,2)` is 54.49 on Trino, 54.492885 on Sail
     and a `double` on DuckDB.
   - **Doubles:** averaged as a `double`, the engines differ in the last digits, until the
     result is cast to a decimal.
   - **Dialects:** Trino refuses an alias in `GROUP BY` and has no exact `median`.
   - **Time zones:** in a Warsaw session, Sail and DuckDB move late-evening events to the
     next day, while Trino keeps the zone the value has, UTC.

Each notebook ends with exercises. `notebooks/solutions/` has the answers, each checked by
an `assert`:

- time travel on three engines;
- a column added by Trino, written by DuckDB and read by Sail;
- each snapshot's writer, found from its summary and its file names;
- revenue per weekday, through a calendar table, because `extract(dow ...)` numbers the
  days three ways;
- an exact median that runs on Trino;
- page views per Warsaw day, with the time zone written in the query.

## Choices worth knowing

- **One engine owns each table.** Sail writes the shop's tables. The notebooks let Trino
  and DuckDB write only to tables of their own (`lakehouse.nb01`, `lakehouse.solutions01`),
  because the table enforces nothing between writers.
- **Every session in UTC.** The code sets Sail's and DuckDB's session time zone, and
  Trino's server runs in UTC. Notebook 02 shows what another zone changes.
- **Exact comparisons** (`src/trino_on_iceberg/compare.py`). A tolerance would pass the
  average order at 54.49 and 54.492885. `ask` keeps each engine's rows as Python values
  and its types as the engine names them, and a refused query counts as an answer.
- **A new DuckDB connection per read in the notebooks.** It lists the catalog afresh, so it
  sees tables the other engines created after an earlier connection attached it.
- **The catalog is the same as in
  [pyspark-iceberg-maintenance](https://github.com/jjabuk/pyspark-iceberg-maintenance):**
  Polaris on Postgres, Garage without STS, so Polaris hands out no credentials and every
  engine signs with the stack's one S3 key.
- **Harlequin** (`make sql`) opens Trino with the shop's tables in its catalog pane. Its
  Trino adapter uses `--catalog` and `--schema` only to filter that pane, so a query names
  the table in full: `SELECT * FROM lakehouse.shop.orders`.

## Running it locally

- **Ports:**
  - Garage on 3950;
  - Polaris on 8195;
  - Sail on 50091;
  - Trino on 8095.

  All of them listen on localhost only, because none of them has authentication here. They
  do not collide with the other repositories of the course.
- **Memory:**
  - Trino's container is capped at 2.5 GB, a 1.2 GB heap plus what the JVM needs besides
    it, and it uses about 1.8 GB;
  - Polaris and Sail use about 300 MB each.

  Docker needs about 3 GB free.
- **Versions:**
  - Trino 484;
  - Sail 0.8.0 with `pyspark-client` 4.3.0;
  - Polaris 1.9.1;
  - Garage 2.6.0;
  - DuckDB 2.0.0 with its iceberg extension.
- `make test` runs the unit tests without the stack. `make test-integration` writes a table
  of its own with each engine on the running stack. `make notebooks` runs every notebook
  and solution as a script.

`make down` stops the stack; `make reset` also deletes its volumes; `make clean` deletes the
data.

## Layout

```
infra/                 garage (config, bucket and key), polaris (schema, catalog), sail (image),
                       trino (config, JVM, the catalog file lakehouse.properties)
src/trino_on_iceberg/  load (Sail writes the shop's tables), engines (a client per engine,
                       results as polars or as rows and types), compare (the same question on
                       three engines), CLI
notebooks/             marimo notebooks, plain .py files; solutions/ answers the exercises
docs/                  the notebooks run and exported to HTML (make export), served by GitHub Pages
tests/                 the comparison; tests/integration writes and reads on the running stack
```
