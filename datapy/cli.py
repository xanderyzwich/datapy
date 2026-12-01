"""
Command line entry point: query a data file without setting up a database.

    datapy 'select name, $3 from people.csv where age > 40'
    datapy -sa from people.csv where age '>' 40

Flags follow the `tar` pattern: one operation flag (`-s` to select) plus
modifier flags that can be combined with it (`-sa` to select all columns).
This module uses only the public `datapy` API.
"""

from __future__ import annotations

import argparse
import csv
import os
import sys

from datapy import DatapyError, __version__, query

EPILOG = """\
examples:
  datapy 'select name, job from people.csv where age > 40'
  datapy -s name, job from people.csv where age '>' 40
  datapy -sa from people.csv
  cat people.csv | datapy -sa from - where '$2 > 40'

Quote the query so the shell does not expand * or $1. Single quotes around
the whole query are safest:
  datapy 'select $1 from people.csv where $2 > 40'

exit status: 0 on success, 1 if the query or file is invalid, 2 on a usage error.
"""


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="datapy",
        usage="%(prog)s [options] [--] QUERY...",
        description="Query a delimited data file with SQL.",
        epilog=EPILOG,
        formatter_class=argparse.RawDescriptionHelpFormatter,
        add_help=False,
    )
    parser.add_argument(
        "query",
        metavar="QUERY",
        nargs="*",
        help="the statement to run; words are joined with spaces. "
        "Name the file in the from clause, or use - for standard input",
    )

    operations = parser.add_argument_group("operations")
    operations.add_argument(
        "-s",
        "--select",
        action="store_true",
        help="select: QUERY starts after the word 'select'",
    )

    modifiers = parser.add_argument_group("modifiers")
    modifiers.add_argument(
        "-a",
        "--all",
        action="store_true",
        help="with -s, select all columns: QUERY starts at 'from'",
    )
    modifiers.add_argument(
        "-f",
        "--file",
        action="store_true",
        help="query a data file directly (the default, and the only mode so far)",
    )
    modifiers.add_argument(
        "-d",
        "--delimiter",
        metavar="CHAR",
        default=",",
        help="field delimiter for input and output, e.g. ';' or '\\t' (default ',')",
    )
    modifiers.add_argument(
        "-H",
        "--no-header",
        action="store_true",
        help="the first line is data; refer to columns as $1, $2...",
    )

    other = parser.add_argument_group("other")
    other.add_argument(
        "-h", "--help", action="help", help="show this help message and exit"
    )
    other.add_argument(
        "-V",
        "--version",
        action="version",
        version=f"%(prog)s {__version__}",
        help="show the version and exit",
    )
    return parser


def build_statement(parser: argparse.ArgumentParser, args: argparse.Namespace) -> str:
    """Turn the operation flags and query words into one statement."""
    statement = " ".join(args.query).strip()
    starts_with_select = statement.lower().startswith("select")
    if args.all:
        if not args.select:
            parser.error("-a/--all needs -s/--select (use -sa)")
        if starts_with_select:
            parser.error("-sa already supplies 'select *': start QUERY at 'from'")
        return "select * " + statement
    if args.select and not starts_with_select:
        return "select " + statement
    return statement


def main(argv: list[str] | None = None) -> int:
    """Run the command line and return its exit status."""
    parser = build_parser()
    args = parser.parse_args(argv)
    if not args.query:
        parser.print_help(sys.stderr)
        return 2

    statement = build_statement(parser, args)
    delimiter = "\t" if args.delimiter == "\\t" else args.delimiter
    try:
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
