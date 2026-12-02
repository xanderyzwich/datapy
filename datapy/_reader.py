"""Read a delimited text file lazily and work out the type of each column."""

from __future__ import annotations

import csv
import itertools
import re
import sys

from datapy._errors import DatapyError

_INTEGER = re.compile(r"[+-]?(?:0|[1-9]\d*)")
_REAL = re.compile(r"[+-]?(?:(?:0|[1-9]\d*)(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?")
_INT64_LIMIT = 2**63

#: The file name that means "read standard input", as in most Unix tools.
STDIN = "-"

#: Column types are decided from this many rows at the start of the file, so
#: that the rest of it never has to be held in memory.
SAMPLE_ROWS = 1000


#: The type of a column of whole numbers too large for SQLite's 64-bit
#: integer. It is stored as text and compared by `compare_numbers`.
BIG = "BIG"
#: The collation that compares such a column.
NUMBER_ORDER = "datapy_number"


def column_type(values: list) -> str:
    """Pick a type for a column from a sample of its values.

    A column is numeric only if every non-empty sampled value is; values such
    as ``00123`` are compared as text.
    """
    present = [value.strip() for value in values if value and value.strip()]
    if present and all(_INTEGER.fullmatch(value) for value in present):
        if all(-_INT64_LIMIT <= int(value) < _INT64_LIMIT for value in present):
            return "INTEGER"
        return BIG
    if present and all(_REAL.fullmatch(value) for value in present):
        return "REAL"
    return "TEXT"


def _number(text: str):
    try:
        return int(text)
    except ValueError:
        try:
            return float(text)
        except ValueError:
            return None


def compare_numbers(left: str, right: str) -> int:
    """Order two values as numbers, exactly, however many digits they have.

    SQLite calls this for every comparison on a `BIG` column, which is slower
    than its own comparison but does not round. A value that is not a number
    sorts after every number, as it does in SQLite.
    """
    a, b = _number(left), _number(right)
    if a is None or b is None:
        if a is not None:
            return -1
        if b is not None:
            return 1
        a, b = left, right
    return (a > b) - (a < b)


class Source:
    """An open data file: its column names, column types and a stream of rows.

    Only the header and the first `SAMPLE_ROWS` rows are read up front. The
    rest is read as `rows()` is consumed, which can happen once.
    """

    def __init__(self, path: str, *, header: bool, delimiter: str, text=()):
        if len(delimiter) != 1:
            raise DatapyError(
                f"delimiter must be a single character, got {delimiter!r}"
            )
        self.path = path
        self.label = "standard input" if path == STDIN else path
        self._handle = None
        try:
            if path == STDIN:
                handle = sys.stdin
            else:
                handle = self._handle = open(path, newline="", encoding="utf-8-sig")
        except OSError as error:
            raise DatapyError(self._cannot("read", error)) from error
        self._reader = csv.reader(handle, delimiter=delimiter, skipinitialspace=True)

        try:
            first = next(self._lines(), None)
            if first is None:
                raise DatapyError(f"{self.label} is empty")
            if header:
                self.columns = [
                    name.strip() or f"${i}" for i, name in enumerate(first, start=1)
                ]
                leading = []
            else:
                self.columns = [f"${i}" for i in range(1, len(first) + 1)]
                leading = [self._fit(first)]
            self._check_names()
            self._rest = self._fitted()
            self._sample = leading + list(
                itertools.islice(self._rest, SAMPLE_ROWS - len(leading))
            )
            forced = self._positions(text)
            self.types = [
                (
                    "TEXT"
                    if i in forced
                    else column_type([row[i] for row in self._sample])
                )
                for i in range(len(self.columns))
            ]
        except BaseException:
            self.close()
            raise

    @property
    def numeric(self) -> list[str]:
        """The columns that are compared as numbers."""
        return [
            name
            for name, kind in zip(self.columns, self.types)
            if kind in ("INTEGER", "REAL")
        ]

    def rows(self):
        """Every row in the file, each padded to the full width. Single use."""
        sample, self._sample = self._sample, []
        return itertools.chain(sample, self._rest)

    def close(self) -> None:
        if self._handle is not None:
            self._handle.close()
            self._handle = None

    def _cannot(self, verb: str, error: Exception) -> str:
        return (
            f"cannot {verb} {self.label}: {getattr(error, 'strerror', None) or error}"
        )

    def _lines(self):
        """Non-blank lines, with read and parse failures turned into DatapyError."""
        while True:
            try:
                row = next(self._reader)
            except StopIteration:
                return
            except OSError as error:
                raise DatapyError(self._cannot("read", error)) from error
            except (csv.Error, UnicodeDecodeError) as error:
                raise DatapyError(self._cannot("parse", error)) from error
            if row:
                yield row

    def _fit(self, row: list) -> list:
        width = len(self.columns)
        if len(row) > width:
            raise DatapyError(
                f"{self.label}: line {self._reader.line_num} has {len(row)} fields, "
                f"expected {width}"
            )
        if len(row) < width:
            row.extend([None] * (width - len(row)))
        return row

    def _fitted(self):
        for row in self._lines():
            yield self._fit(row)

    def _check_names(self) -> None:
        seen = set()
        for name in self.columns:
            if name.lower() in seen:
                raise DatapyError(
                    f"{self.label} has more than one column named {name!r}"
                )
            seen.add(name.lower())

    def _positions(self, names) -> set[int]:
        """Resolve column names or $N references to column positions."""
        if isinstance(names, str):
            names = [names]
        lowered = [name.lower() for name in self.columns]
        positions = set()
        for name in names:
            name = name.strip()
            if re.fullmatch(r"\$\d+", name) and 1 <= int(name[1:]) <= len(lowered):
                positions.add(int(name[1:]) - 1)
            elif name.lower() in lowered:
                positions.add(lowered.index(name.lower()))
            else:
                raise DatapyError(f"{self.label} has no column {name!r}")
        return positions
