"""Ask the three engines the same question, and compare the answers exactly.

`ask` runs one query text on each engine (or one text per engine, where the dialects
differ) and keeps, per engine, the rows as Python values and the column types as the engine
names them. Rows are compared exactly: `Decimal('54.49') != Decimal('54.492885')`, and two
doubles must be equal to the last bit. Only the order of the rows is left out, when the
query does not fix it.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field

import polars as pl

ENGINES = ("Sail", "Trino", "DuckDB")


@dataclass
class Answer:
    rows: list[tuple] | None = None
    types: list[str] = field(default_factory=list)
    error: str | None = None


@dataclass
class Answers:
    by_engine: dict[str, Answer]

    def rows(self, engine: str) -> list[tuple]:
        answer = self.by_engine[engine]
        assert answer.rows is not None, f"{engine} failed: {answer.error}"
        return answer.rows

    def same(self, *engines: str, ordered: bool = True) -> bool:
        """Whether these engines (all three by default) returned the same rows."""
        engines = engines or ENGINES
        rows = [self.rows(e) if ordered else sorted(self.rows(e), key=repr) for e in engines]
        return all(r == rows[0] for r in rows[1:])

    def table(self) -> pl.DataFrame:
        """One row per engine: its first rows, its types, or its error, as text."""
        return pl.DataFrame(
            [
                {
                    "engine": engine,
                    "answer": "" if a.rows is None else _show(a.rows),
                    "types": ", ".join(a.types),
                    "error": a.error or "",
                }
                for engine, a in self.by_engine.items()
            ]
        )


def _show(rows: list[tuple], limit: int = 3) -> str:
    shown = "; ".join(", ".join(str(v) for v in row) for row in rows[:limit])
    return shown + (f"; … ({len(rows)} rows)" if len(rows) > limit else "")


Runner = Callable[[str], Answer]


def ask(runners: Mapping[str, Runner], sql: str | Mapping[str, str]) -> Answers:
    """Run `sql` (one text, or one per engine) on each engine; an error is an answer too."""
    answers = {}
    for engine, run in runners.items():
        text = sql if isinstance(sql, str) else sql[engine]
        try:
            answers[engine] = run(text)
        except Exception as exc:  # noqa: BLE001 - a refused query is a result here
            answers[engine] = Answer(error=_first_line(exc))
    return Answers(answers)


def _first_line(exc: Exception) -> str:
    text = str(exc).strip().splitlines()[0]
    # Trino's errors: keep the message, drop the query id.
    if "message=" in text:
        text = text.split("message=", 1)[1].split(", query_id")[0].strip('"')
    return text[:160]
