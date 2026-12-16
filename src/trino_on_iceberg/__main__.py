"""`load`: Sail writes the shop's tables from the files in data/."""

from __future__ import annotations

import argparse

from trino_on_iceberg import engines, load
from trino_on_iceberg.env import stack_env


def main() -> None:
    parser = argparse.ArgumentParser(prog="trino_on_iceberg")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("load", help="write lakehouse.shop.* with Sail, from the files in data/")
    parser.parse_args()
    for table, rows in load.load(engines.sail(stack_env())).items():
        print(f"{load.SCHEMA}.{table}: {rows} rows")


if __name__ == "__main__":
    main()
