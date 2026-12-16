from decimal import Decimal

from trino_on_iceberg.compare import Answer, Answers, ask


def answers(**rows) -> Answers:
    return Answers({engine: Answer(rows=r, types=["x"]) for engine, r in rows.items()})


def test_same_is_exact_for_decimals_and_doubles():
    assert answers(Sail=[(Decimal("54.49"),)], Trino=[(Decimal("54.490"),)]).same("Sail", "Trino")
    assert not answers(Sail=[(Decimal("54.492885"),)], Trino=[(Decimal("54.49"),)]).same(
        "Sail", "Trino"
    )
    assert not answers(Sail=[(54.49288532675708,)], Trino=[(54.49288532675707,)]).same(
        "Sail", "Trino"
    )


def test_same_can_ignore_the_order_of_rows():
    a = answers(Sail=[(1,), (2,)], Trino=[(2,), (1,)], DuckDB=[(1,), (2,)])
    assert not a.same()
    assert a.same(ordered=False)


def test_ask_keeps_an_error_as_an_answer():
    def refuses(sql):
        raise RuntimeError(
            'TrinoUserError(type=USER_ERROR, name=COLUMN_NOT_FOUND, message="line 1:9: '
            "Column 'day' cannot be resolved\", query_id=20261216_1)"
        )

    def answers_one(sql):
        return Answer(rows=[(1,)], types=["bigint"])

    a = ask({"Sail": answers_one, "Trino": refuses}, "SELECT 1")
    assert a.by_engine["Trino"].error == "line 1:9: Column 'day' cannot be resolved"
    assert a.table()["error"].to_list() == ["", "line 1:9: Column 'day' cannot be resolved"]


def test_ask_takes_one_text_per_engine():
    seen = {}

    def runner(name):
        def run(sql):
            seen[name] = sql
            return Answer(rows=[], types=[])

        return run

    ask({"Sail": runner("Sail"), "Trino": runner("Trino")}, {"Sail": "a", "Trino": "b"})
    assert seen == {"Sail": "a", "Trino": "b"}
