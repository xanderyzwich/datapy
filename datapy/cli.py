"""
Command line entry point: query a data file without setting up a database.

    datapy -sa people.csv -w 'age > 40' -o name
    datapy -s name,job people.csv -w 'age > 40'
    datapy 'select name, $3 from people.csv where age > 40'

Flags follow the `tar` pattern: one operation flag (`-s` to select) plus
modifier flags that can be combined with it (`-sa` to select all columns).
Each part of the query is its own flag followed by its value, in any order.
This module uses only the public `datapy` API.
"""

from __future__ import annotations

import argparse
import csv
import errno
import os
import re
import sys

from datapy import DatapyError, Schema, __version__, schema_of, stream

USAGE = """\
%(prog)s -sa FILE [-w CONDITION] [-g COLUMNS] [-o COLUMNS] [-l COUNT]
       %(prog)s -s COLUMNS FILE [-w CONDITION] [-g COLUMNS] [-o COLUMNS] [-l COUNT]
       %(prog)s -sa FILE -q 'CLAUSES'
       %(prog)s 'STATEMENT'
       %(prog)s --schema-of FILE SCHEMA"""

EPILOG = """\
arguments:
  FILE        the data file to query. Leave it out, or use -, to read
              standard input
  COLUMNS     with -s, the columns to select, as one argument:
              name,job or 'name, $3'
  STATEMENT   without -s, a whole select statement in one set of quotes
  SCHEMA      with --schema-of, the file to write the schema to, or - to
              print it

examples:
  datapy -sa people.csv
  datapy -sa people.csv -w 'age > 40' -o name
  datapy -sa people.csv -o 'age desc' -l 10
  datapy -s 'job, count(*)' people.csv -g job
  datapy -sa people.csv -q 'where age > 40 order by name'
  datapy 'select name, job from people.csv where age > 40'
  cat people.csv | datapy -sa -w '$2 > 40' | head
  datapy --schema-of orders.csv orders.json
  datapy -sa orders-2026-12.csv --schema orders.json -w 'amount > 990'

Rows are read and written as they go, so a query that only picks columns and
filters rows (-s, -w, -l) uses a small, fixed amount of memory on a file of
any size. Sorting, grouping and counting need every row first: those load
the file into a temporary database on disk, not into memory.

A column is compared as a number when every value in its first 1,000 rows is
one, unless --schema says what each column is. Use -t to compare a column as
text. Values are written out exactly as they are in the file.

Put each value in single quotes. Without them the shell treats > and < as
redirects and expands * and $1. Use double quotes when the value contains
text in single quotes:
  datapy -sa people.csv -w "name = 'Ann'"

Every row must have one field per column. A row that does not stops the
query, because its values can no longer be matched to columns; -k leaves
such rows out instead. A comma inside a quoted field is not a new field.

exit status: 0 on success, 1 if the query or file is invalid, 2 on a usage error.
"""

#: Output is flushed this often so that downstream commands see rows promptly.
FLUSH_ROWS = 1000

_CLAUSES = re.compile(r"\s*(where|order\s+by|group\s+by|having|limit)\s+\S", re.I)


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

    operations.add_argument(
        "--schema-of",
        action="store_true",
        help="describe FILE's columns and their types as JSON, and write it "
        "to SCHEMA to reuse with --schema",
    )

    clauses = parser.add_argument_group(
        "clauses", "With -s. Each takes one value, and they can be in any order."
    )
    clauses.add_argument(
        "-w",
        "--where",
        metavar="CONDITION",
        action="append",
        default=[],
        help="only rows matching CONDITION, e.g. -w 'age > 40'. "
        "Repeat it to require every condition",
    )
    clauses.add_argument(
        "-g",
        "--group",
        metavar="COLUMNS",
        action="append",
        default=[],
        help="one row per distinct value of COLUMNS, for use with count(*), "
        "sum() and the like",
    )
    clauses.add_argument(
        "-o",
        "--order",
        metavar="COLUMNS",
        action="append",
        default=[],
        help="sort by COLUMNS, e.g. -o name or -o 'age desc'",
    )
    clauses.add_argument(
        "-l",
        "--limit",
        metavar="COUNT",
        type=int,
        help="return at most COUNT rows",
    )
    clauses.add_argument(
        "-q",
        "--query",
        dest="clauses",
        metavar="CLAUSES",
        help="everything from 'where' to the end as one SQL string, "
        "instead of -w, -g, -o and -l",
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
        help="field delimiter for input and output, e.g. ';' or '\\t' "
        "(default ',', or the schema's)",
    )
    modifiers.add_argument(
        "-t",
        "--text",
        metavar="COLUMNS",
        action="append",
        default=[],
        help="compare these columns as text even if they look like numbers, "
        "e.g. -t zip or -t 'zip, $4'",
    )
    modifiers.add_argument(
        "-H",
        "--no-header",
        action="store_true",
        help="the first line is data; refer to columns as $1, $2...",
    )

    modifiers.add_argument(
        "-k",
        "--skip-bad-rows",
        action="store_true",
        help="keep going past rows with the wrong number of fields, leaving "
        "them out and reporting how many, instead of stopping at the first",
    )

    modifiers.add_argument(
        "--schema",
        metavar="SCHEMA",
        help="read FILE with the column types, delimiter and header of a schema "
        "saved by --schema-of, instead of guessing the types",
    )
    modifiers.add_argument(
        "--force",
        action="store_true",
        help="with --schema-of, replace SCHEMA if it already exists",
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


def _without_keyword(value: str, keyword: str) -> str:
    """Accept `-w 'where age > 40'` as well as `-w 'age > 40'`."""
    return re.sub(rf"^\s*{keyword}\s+", "", value, flags=re.I).strip()


def build_clauses(parser: argparse.ArgumentParser, args: argparse.Namespace) -> str:
    """Assemble the clause flags in SQL order, whatever order they were given in."""
    flags_used = args.where or args.group or args.order or args.limit is not None
    if args.clauses is not None:
        if flags_used:
            parser.error("-q/--query replaces -w, -g, -o and -l: use one or the other")
        if not _CLAUSES.match(args.clauses):
            parser.error(
                "-q/--query must start with where, order by, group by, having "
                f"or limit, got {args.clauses!r}"
            )
        return args.clauses.strip()

    where = [_without_keyword(value, "where") for value in args.where]
    group = [_without_keyword(value, r"group\s+by") for value in args.group]
    order = [_without_keyword(value, r"order\s+by") for value in args.order]
    for flag, values in (("-w", where), ("-g", group), ("-o", order)):
        if any(not value for value in values):
            parser.error(f"{flag} needs a value")
    if args.limit is not None and args.limit < 0:
        parser.error("-l/--limit cannot be negative")

    parts = []
    if where:
        parts.append("where " + " and ".join(f"({value})" for value in where))
    if group:
        parts.append("group by " + ", ".join(group))
    if order:
        parts.append("order by " + ", ".join(order))
    if args.limit is not None:
        parts.append(f"limit {args.limit}")
    return " ".join(parts)


def build_statement(parser: argparse.ArgumentParser, args: argparse.Namespace) -> str:
    """Turn the flags and arguments into one statement."""
    words = args.query
    if args.all and not args.select:
        parser.error("-a/--all needs -s/--select (use -sa)")
    clauses = build_clauses(parser, args)

    if not args.select:
        if clauses:
            parser.error("-w, -g, -o, -l and -q need -s/--select")
        if len(words) != 1:
            parser.error(
                "a statement must be one argument: put it in quotes, " "or use -s / -sa"
            )
        return words[0]

    names = ["FILE"] if args.all else ["COLUMNS", "FILE"]
    form = "-sa FILE" if args.all else "-s COLUMNS FILE"
    if len(words) == len(names) - 1 and not sys.stdin.isatty():
        if words and os.path.isfile(words[0]):
            # In a script standard input is never a terminal, so a forgotten
            # COLUMNS would otherwise be read as "this file's name is a
            # column, and the data is piped in".
            parser.error(
                f"missing COLUMNS: {words[0]!r} is a file. Expected {form}, "
                "or -sa FILE for every column"
            )
        words = words + ["-"]  # FILE left out and input is piped in
    if len(words) < len(names):
        parser.error(f"missing {names[len(words)]}: expected {form}")
    if len(words) > len(names):
        parser.error(
            f"unexpected argument {words[len(names)]!r}: expected {form}, then "
            "-w, -g, -o, -l or -q for the rest of the query"
        )

    columns = "*" if args.all else words[0].strip()
    file = words[-1]
    if not columns:
        parser.error("COLUMNS is empty")
    if '"' in file:
        parser.error('FILE cannot contain a double quote (")')
    return f'select {columns} from "{file}" {clauses}'.rstrip()


def main(argv: list[str] | None = None) -> int:
    """Run the command line and return its exit status."""
    parser = build_parser()
    argv = sys.argv[1:] if argv is None else list(argv)
    if not argv:
        parser.print_help(sys.stderr)
        return 2
    # Everything after "--" is an argument, even if it starts with a dash.
    literal = []
    if "--" in argv:
        split = argv.index("--")
        argv, literal = argv[:split], argv[split + 1 :]
    args = parser.parse_intermixed_args(argv)
    args.query += literal

    if args.schema_of:
        return _write_schema(parser, args)
    if args.force:
        parser.error("--force only applies to --schema-of")
    statement = build_statement(parser, args)
    try:
        return _write(statement, args)
    except OSError as error:
        if not _reader_went_away(error):
            raise
        # `datapy ... | head`: the reader has all it wants. Stop reading the
        # file and exit quietly, as other tools do. Python would otherwise
        # complain again when it flushes standard output on the way out.
        try:
            os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
        except (OSError, ValueError):
            pass  # standard output is not a real file
        return 0


class _LineEnding:
    """Writes what the csv module writes, ending lines with `ending` instead.

    Before Python 3.11 the csv module quoted a field only if it held a
    character of the line terminator, so with a terminator of "\\n" a field
    holding a bare "\\r" was written unquoted, and with "\\r" one holding
    "\\n" was: either way the output no longer read back as the same rows.
    The writer is given "\\r\\n", which makes it quote both, and each row's
    terminator is swapped for the ending wanted as the row is written.
    """

    def __init__(self, out, ending: str):
        self._out = out
        self._ending = ending

    def write(self, text: str):
        if text.endswith("\r\n"):
            text = text[:-2] + self._ending
        return self._out.write(text)


def _csv_writer(out, delimiter: str, ending: str, legacy=sys.version_info < (3, 11)):
    """A csv writer that ends lines with `ending` and quotes line breaks."""
    if legacy:
        return csv.writer(
            _LineEnding(out, ending), delimiter=delimiter, lineterminator="\r\n"
        )
    return csv.writer(out, delimiter=delimiter, lineterminator=ending)


def _write_schema(parser: argparse.ArgumentParser, args: argparse.Namespace) -> int:
    """Describe a data file and write the schema to the file named."""
    if args.select or args.all or len(args.query) != 2:
        parser.error("expected --schema-of FILE SCHEMA")
    if args.schema:
        parser.error("--schema does not apply to --schema-of")
    if build_clauses(parser, args):
        parser.error("-w, -g, -o, -l and -q do not apply to --schema-of")
    data, target = args.query
    if target != "-" and os.path.exists(target) and os.path.samefile(data, target):
        parser.error(f"{target} is the data file; give the schema another name")
    delimiter = _delimiter(args) or ","
    text = [name for value in args.text for name in value.split(",") if name.strip()]
    try:
        schema = schema_of(
            data, header=not args.no_header, delimiter=delimiter, text=text
        )
        schema.save(target, force=args.force)
    except DatapyError as error:
        print(f"datapy: error: {error}", file=sys.stderr)
        return 1
    return 0


def _delimiter(args: argparse.Namespace) -> str | None:
    """The -d value, with the two characters \\t read as a tab."""
    return "\t" if args.delimiter == "\\t" else args.delimiter


def _reader_went_away(error: OSError, windows: bool = os.name == "nt") -> bool:
    """Whether an error means whatever was reading our output has closed it."""
    if isinstance(error, BrokenPipeError):
        return True
    # Windows reports a closed pipe as an invalid argument.
    return windows and error.errno == errno.EINVAL


def _write(statement: str, args: argparse.Namespace) -> int:
    """Run the statement and write its rows to standard output as csv."""
    if hasattr(sys.stdout, "reconfigure"):
        # Input is read as UTF-8 whatever the locale, so output is written
        # the same way: what was read can always be written back. Line
        # endings are written as given, not translated (as Windows would).
        sys.stdout.reconfigure(encoding="utf-8", newline="")
    text = [name for value in args.text for name in value.split(",") if name.strip()]
    try:
        schema = Schema.load(args.schema) if args.schema else None
        # As given here, else as in the schema, else the defaults.
        delimiter = _delimiter(args) or (schema.delimiter if schema else ",")
        header = not args.no_header and (schema.header if schema else True)
        with stream(
            statement,
            header=header,
            delimiter=delimiter,
            text=text,
            skip_bad_rows=args.skip_bad_rows,
            schema=schema,
            typed=False,  # written out as text, exactly as in the file
        ) as rows:
            # Lines end the way they do in the file that was read.
            writer = _csv_writer(sys.stdout, delimiter, rows.line_ending)
            if header:
                writer.writerow(rows.columns)
            for count, row in enumerate(rows, start=1):
                writer.writerow(row)
                if count % FLUSH_ROWS == 0:
                    sys.stdout.flush()
        sys.stdout.flush()
        for name, count in rows.unfit.items():
            found = (
                "1 value is not a number"
                if count == 1
                else f"{count} values are not numbers"
            )
            print(
                f"datapy: {found} in column {name!r}, so treated as empty",
                file=sys.stderr,
            )
        if rows.skipped:
            noun = "row" if rows.skipped == 1 else "rows"
            print(
                f"datapy: skipped {rows.skipped} {noun} with the wrong number "
                "of fields",
                file=sys.stderr,
            )
    except DatapyError as error:
        sys.stdout.flush()
        print(f"datapy: error: {error}", file=sys.stderr)
        return 1
    return 0
