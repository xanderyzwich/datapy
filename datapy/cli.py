"""
Command line interface: query a data file without setting up a database.

    datapy 'select name, $3 from people.csv where age > 40'
    datapy -fa from people.csv where age '>' 40
"""

from __future__ import annotations

import argparse
import csv
import os
import sys

from datapy import __version__
from datapy.engine import DatapyError, query

EPILOG = """\
Quote the query so the shell does not expand * or $1:
  datapy 'select $1, name from people.csv where age > 40'
  datapy "select * from people.csv where name = 'Ann'"
"""


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="datapy",
        description="Query a delimited data file with SQL.",
        epilog=EPILOG,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "query", nargs="*", help="the statement to run; words are joined with spaces"
    )
    parser.add_argument(
        "-f",
        "--file",
        action="store_true",
        help="query a data file directly (the default)",
    )
    parser.add_argument(
        "-s", "--select", action="store_true", help="start the query with 'select'"
    )
    parser.add_argument(
        "-a", "--all", action="store_true", help="start the query with 'select *'"
    )
    parser.add_argument(
        "-d",
        "--delimiter",
        default=",",
        help="field delimiter, e.g. ';' or '\\t' (default ',')",
    )
    parser.add_argument(
        "--no-header",
        action="store_true",
        help="the first line is data; use $1, $2... for columns",
    )
    parser.add_argument(
        "--version", action="version", version=f"%(prog)s {__version__}"
    )
    return parser


def build_statement(words: list[str], *, select: bool, select_all: bool) -> str:
    statement = " ".join(words).strip()
    starts_with_select = statement.lower().startswith("select")
    if select_all:
        if starts_with_select:
            raise DatapyError(
                "-a already supplies 'select *': start the query at 'from'"
            )
        return "select * " + statement
    if select and not starts_with_select:
        return "select " + statement
    return statement


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if not args.query:
        parser.print_help(sys.stderr)
        return 2

    delimiter = "\t" if args.delimiter == "\\t" else args.delimiter
    try:
        statement = build_statement(args.query, select=args.select, select_all=args.all)
        result = query(statement, header=not args.no_header, delimiter=delimiter)
    except DatapyError as error:
        print(f"datapy: error: {error}", file=sys.stderr)
        return 1

    try:
        writer = csv.writer(sys.stdout, delimiter=delimiter, lineterminator="\n")
        if not args.no_header:
            writer.writerow(result.columns)
        writer.writerows(tuple(row) for row in result)
        sys.stdout.flush()
    except BrokenPipeError:
        # The reader went away (e.g. `datapy ... | head`); exit quietly.
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
    return 0
