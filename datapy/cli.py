"""
Command line entry point: query a data file without setting up a database.

    datapy -sa people.csv 'where age > 40 order by age'
    datapy -s name,job people.csv 'where age > 40'
    datapy 'select name, $3 from people.csv where age > 40'

Flags follow the `tar` pattern: one operation flag (`-s` to select) plus
modifier flags that can be combined with it (`-sa` to select all columns).
This module uses only the public `datapy` API.
"""

from __future__ import annotations

import argparse
import csv
import os
import re
import sys

from datapy import DatapyError, __version__, query

USAGE = """\
%(prog)s -sa [options] FILE ['CLAUSES']
       %(prog)s -s [options] COLUMNS FILE ['CLAUSES']
       %(prog)s [options] 'STATEMENT'"""

EPILOG = """\
arguments:
  FILE        the data file to query, or - for standard input
  COLUMNS     with -s, the columns to select, as one argument:
              name,job or 'name, $3'
  CLAUSES     with -s, the rest of the statement in one set of quotes:
              'where age > 40 order by age'
  STATEMENT   without -s, a whole select statement in one set of quotes

examples:
  datapy -sa people.csv
  datapy -sa people.csv 'where age > 40 order by age'
  datapy -s name,job people.csv 'where age > 40'
  datapy 'select name, job from people.csv where age > 40'
  cat people.csv | datapy -sa - 'where $2 > 40'

CLAUSES is everything after the file, in one set of quotes. Without the
quotes the shell treats > and < as redirects and expands * and $1. Use
double quotes when the clause contains a text value:
  datapy -sa people.csv "where name = 'Ann'"

exit status: 0 on success, 1 if the query or file is invalid, 2 on a usage error.
"""

_CLAUSE = re.compile(r"\s*(where|order\s+by|group\s+by|having|limit)\s+\S", re.I)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="datapy",
        usage=USAGE,
        description="Query a delimited data file with SQL.",
        epilog=EPILOG,
        formatter_class=argparse.RawDescriptionHelpFormatter,
        add_help=False,
    )
    parser.add_argument("query", metavar="ARG", nargs="*", help=argparse.SUPPRESS)

    operations = parser.add_argument_group("operations")
    operations.add_argument(
        "-s",
        "--select",
        action="store_true",
        help="select COLUMNS from FILE",
    )

    modifiers = parser.add_argument_group("modifiers")
    modifiers.add_argument(
        "-a",
        "--all",
        action="store_true",
        help="with -s, select all columns, so COLUMNS is left out",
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
    """Turn the operation flags and arguments into one statement."""
    words = args.query
    if args.all and not args.select:
        parser.error("-a/--all needs -s/--select (use -sa)")

    if not args.select:
        if len(words) != 1:
            parser.error(
                "a statement must be one argument: put it in quotes, " "or use -s / -sa"
            )
        return words[0]

    names = ["FILE"] if args.all else ["COLUMNS", "FILE"]
    form = "-sa FILE ['CLAUSES']" if args.all else "-s COLUMNS FILE ['CLAUSES']"
    if len(words) < len(names):
        parser.error(f"missing {names[len(words)]}: expected {form}")
    if len(words) > len(names) + 1:
        parser.error(
            f"too many arguments: expected {form}, with everything after "
            "FILE in one set of quotes"
        )

    columns = "*" if args.all else words[0].strip()
    file = words[len(names) - 1]
    clauses = words[len(names)].strip() if len(words) > len(names) else ""
    if not columns:
        parser.error("COLUMNS is empty")
    if '"' in file:
        parser.error('FILE cannot contain a double quote (")')
    if clauses and not _CLAUSE.match(clauses):
        parser.error(
            f"CLAUSES must start with where, order by, group by, having or limit, "
            f"got {clauses!r}"
        )
    return f'select {columns} from "{file}" {clauses}'.rstrip()


def main(argv: list[str] | None = None) -> int:
    """Run the command line and return its exit status."""
    parser = build_parser()
    argv = sys.argv[1:] if argv is None else list(argv)
    # Everything after "--" is an argument, even if it starts with a dash.
    literal = []
    if "--" in argv:
        split = argv.index("--")
        argv, literal = argv[:split], argv[split + 1 :]
    args = parser.parse_intermixed_args(argv)
    args.query += literal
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
