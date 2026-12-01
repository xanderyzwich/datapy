"""Read a delimited text file and work out the type of each column."""

from __future__ import annotations

import csv
import re
import sys

from datapy._errors import DatapyError

_INTEGER = re.compile(r"[+-]?(?:0|[1-9]\d*)")
_REAL = re.compile(r"[+-]?(?:(?:0|[1-9]\d*)(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?")
_INT64_LIMIT = 2**63


#: The file name that means "read standard input", as in most Unix tools.
STDIN = "-"


def _parse(handle, delimiter: str) -> list[list]:
    reader = csv.reader(handle, delimiter=delimiter, skipinitialspace=True)
    return [row for row in reader if row]


def read_file(
    path: str, *, header: bool, delimiter: str
) -> tuple[list[str], list[list]]:
    """Return the column names and the rows of a file, every value still text."""
    if len(delimiter) != 1:
        raise DatapyError(f"delimiter must be a single character, got {delimiter!r}")
    label = "standard input" if path == STDIN else path
    try:
        if path == STDIN:
            lines = _parse(sys.stdin, delimiter)
        else:
            with open(path, newline="", encoding="utf-8-sig") as handle:
                lines = _parse(handle, delimiter)
    except OSError as error:
        raise DatapyError(f"cannot read {label}: {error.strerror or error}") from error
    except (csv.Error, UnicodeDecodeError) as error:
        raise DatapyError(f"cannot parse {label}: {error}") from error

    if not lines:
        raise DatapyError(f"{label} is empty")

    if header:
        names = [name.strip() or f"${i}" for i, name in enumerate(lines[0], start=1)]
        rows = lines[1:]
    else:
        names = [f"${i}" for i in range(1, len(lines[0]) + 1)]
        rows = lines

    seen = set()
    for name in names:
        if name.lower() in seen:
            raise DatapyError(f"{path} has more than one column named {name!r}")
        seen.add(name.lower())

    width = len(names)
    for number, row in enumerate(rows, start=2 if header else 1):
        if len(row) > width:
            raise DatapyError(
                f"{path}: row {number} has {len(row)} fields, expected {width}"
            )
        row.extend([None] * (width - len(row)))
    return names, rows


def convert(values: list) -> tuple[str, list]:
    """Pick a SQLite type for a column and convert its values to match.

    A column is numeric only if every non-empty value is; values such as
    ``00123`` keep their leading zeros by staying text.
    """
    stripped = [None if value is None else value.strip() for value in values]
    present = [value for value in stripped if value]
    if present and all(_INTEGER.fullmatch(value) for value in present):
        numbers = [int(value) if value else None for value in stripped]
        if all(n is None or -_INT64_LIMIT <= n < _INT64_LIMIT for n in numbers):
            return "INTEGER", numbers
    if present and all(_REAL.fullmatch(value) for value in present):
        return "REAL", [float(value) if value else None for value in stripped]
    return "TEXT", values
