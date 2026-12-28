"""Read a delimited text file lazily and work out the type of each column."""

from __future__ import annotations

import codecs
import csv
import decimal
import io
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


def _windows_1252(error: UnicodeError):
    """Read bytes that are not UTF-8 as Windows-1252, the encoding Excel writes.

    Used as a decoding error handler, so it costs nothing on a file that is
    UTF-8 and only runs on the bytes that are not.
    """
    raw = error.object[error.start : error.end]
    try:
        return raw.decode("cp1252"), error.end
    except UnicodeDecodeError:
        return raw.decode("latin-1"), error.end  # the five bytes cp1252 lacks


codecs.register_error("datapy-windows-1252", _windows_1252)


def _first_line_ending(text: str) -> str:
    """The line ending that ends the first line of `text`; "\\n" if none does.

    The first line is a header or a row of data, so a quoted line break
    inside a field is very unlikely there.
    """
    for index, character in enumerate(text):
        if character == "\n":
            return "\n"
        if character == "\r":
            return "\r\n" if text[index + 1 : index + 2] == "\n" else "\r"
    return "\n"


def decoded(binary) -> tuple[io.TextIOWrapper, str]:
    """Wrap a binary stream as text, and say how its lines end.

    UTF-8, with or without a byte-order mark, is the expected encoding. Bytes
    that are not valid UTF-8 are read as Windows-1252 rather than refused, and
    a UTF-16 byte-order mark (Excel's "Unicode Text") switches to UTF-16.

    Both answers come from the bytes already waiting in the stream's buffer,
    so nothing extra is read. The line ending is that of the first line.
    """
    start = binary.peek(1)
    encoding = "utf-16" if start[:2] in (b"\xff\xfe", b"\xfe\xff") else "utf-8-sig"
    line_ending = _first_line_ending(start.decode(encoding, errors="ignore"))
    text = io.TextIOWrapper(
        binary, encoding=encoding, errors="datapy-windows-1252", newline=""
    )
    return text, line_ending


#: The type of a column of whole numbers too large for SQLite's 64-bit
#: integer. It is stored as text and compared by `compare_numbers`.
BIG = "BIG"
#: The collation that compares such a column.
NUMBER_ORDER = "datapy_number"
#: The type of a column of decimals with more significant digits than a
#: 64-bit float holds. It is stored as text and compared by
#: `compare_decimals`.
PRECISE = "PRECISE"
#: The collation that compares such a column.
DECIMAL_ORDER = "datapy_decimal"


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
        # A float keeps about 15 significant digits, so a value with more
        # can be rounded onto a different one. Only such columns pay for
        # the exact comparison.
        return (
            PRECISE if any(needs_exact_decimal(value) for value in present) else "REAL"
        )
    return "TEXT"


def needs_exact_decimal(text: str) -> bool:
    """Whether a real number needs more precision than a 64-bit float.

    A float keeps about 15 significant digits, so a number with more can
    be rounded onto a different number. The exponent does not count: it
    only moves the point.
    """
    if "." not in text and "e" not in text and "E" not in text:
        return False
    mantissa = re.split("[eE]", text, maxsplit=1)[0]
    digits = mantissa.lstrip("+-").replace(".", "").lstrip("0")
    return len(digits) > 15


def _number(text: str):
    try:
        return int(text)
    except ValueError:
        try:
            return float(text)
        except ValueError:
            return None


def is_number(text) -> bool:
    """Whether a stored value reads as a number. SQL: `datapy_is_number(x)`."""
    return text is None or _number(text) is not None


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


def _decimal(text: str):
    """Read a value as a `Decimal`, exactly, or `None` if it is not a number."""
    if not _REAL.fullmatch(text):
        return None
    try:
        value = decimal.Decimal(text)
    except decimal.InvalidOperation:
        return None
    return value if value.is_finite() else None


def compare_decimals(left: str, right: str) -> int:
    """Order two values as decimals, exactly, however many digits they have.

    SQLite calls this for every comparison on a `PRECISE` column, which is
    slower than its own comparison but does not round. A value that is not
    a number sorts after every number, as it does in SQLite.
    """
    a, b = _decimal(left), _decimal(right)
    if a is None or b is None:
        if a is not None:
            return -1
        if b is not None:
            return 1
        a, b = left, right
    return (a > b) - (a < b)


def _declared_type(declared: dict[str, str], name: str, sampled: str) -> str:
    """The storage type for a column a schema declares.

    The schema decides what the column is. The sample only decides whether
    a column needs an exact comparison: whole numbers too large for SQLite's
    integer, or decimals with more significant digits than a float holds.
    """
    kind = {key.lower(): value for key, value in declared.items()}[name.lower()]
    if kind == "integer":
        return BIG if sampled == BIG else "INTEGER"
    if kind == "decimal":
        return PRECISE if sampled == PRECISE else "REAL"
    return "TEXT"


class Source:
    """An open data file: its column names, column types and a stream of rows.

    Only the header and the first `SAMPLE_ROWS` rows are read up front. The
    rest is read as `rows()` is consumed, which can happen once.
    """

    def __init__(
        self,
        path: str,
        *,
        header: bool,
        delimiter: str,
        text=(),
        skip_bad_rows: bool = False,
        declared: dict[str, str] | None = None,
    ):
        if len(delimiter) != 1:
            raise DatapyError(
                f"delimiter must be a single character, got {delimiter!r}"
            )
        self.path = path
        #: Rows left out so far because they had the wrong number of fields.
        self.skipped = 0
        self._skip_bad_rows = skip_bad_rows
        self.label = "standard input" if path == STDIN else path
        self._handle = None
        self._owned = path != STDIN
        #: How lines end in the file, so that output can end them the same way.
        self.line_ending = "\n"
        try:
            if self._owned:
                handle, self.line_ending = decoded(open(path, "rb"))
                self._handle = handle
            elif hasattr(sys.stdin, "buffer"):
                # Read the bytes ourselves, so that a pipe is decoded exactly
                # as a file is, whatever the locale says.
                handle, self.line_ending = decoded(sys.stdin.buffer)
                self._handle = handle
            else:
                handle = sys.stdin  # replaced with a text stream by the caller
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
                leading = [first]
            if declared is not None:
                self._match(declared, header)
            self._check_names()
            self._rest = self._fitted()
            self._sample = leading + list(
                itertools.islice(self._rest, SAMPLE_ROWS - len(leading))
            )
            forced = self._positions(text)
            self.types = []
            for i, name in enumerate(self.columns):
                sampled = column_type([row[i] for row in self._sample])
                if i in forced:
                    self.types.append("TEXT")
                elif declared is None:
                    self.types.append(sampled)
                else:
                    self.types.append(_declared_type(declared, name, sampled))
        except BaseException:
            self.close()
            raise

    @property
    def numeric(self) -> list[str]:
        """The columns that are compared as numbers."""
        return [name for name, kind in zip(self.columns, self.types) if kind != "TEXT"]

    def rows(self):
        """Every row in the file, each padded to the full width. Single use."""
        sample, self._sample = self._sample, []
        return itertools.chain(sample, self._rest)

    def close(self) -> None:
        handle, self._handle = self._handle, None
        if handle is None:
            return
        if self._owned:
            handle.close()
        else:
            handle.detach()  # leave standard input itself open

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

    def _fitted(self):
        """Rows with one field per column.

        Any other row means the file is damaged or a delimiter is not
        quoted, and its values can no longer be matched to columns: it stops
        the query, or is counted and left out when bad rows are skipped.
        """
        width = len(self.columns)
        for row in self._lines():
            if len(row) == width:
                yield row
            elif self._skip_bad_rows:
                self.skipped += 1
            else:
                fields = "1 field" if len(row) == 1 else f"{len(row)} fields"
                raise DatapyError(
                    f"{self.label}: line {self._reader.line_num} has {fields}, "
                    f"expected {width}"
                )

    def _match(self, declared: dict[str, str], header: bool) -> None:
        """Check the file against a schema's columns, or name them from it."""
        if not header:
            if len(self.columns) != len(declared):
                raise DatapyError(
                    f"{self.label} has {len(self.columns)} fields to a line, "
                    f"but the schema has {len(declared)} columns"
                )
            self.columns = list(declared)
            return
        in_file = {name.lower() for name in self.columns}
        in_schema = {name.lower() for name in declared}
        problems = [
            f"it has no column {name!r}"
            for name in declared
            if name.lower() not in in_file
        ] + [
            f"column {name!r} is not in the schema"
            for name in self.columns
            if name.lower() not in in_schema
        ]
        if problems:
            raise DatapyError(
                f"{self.label} does not match the schema: " + "; ".join(problems)
            )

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
