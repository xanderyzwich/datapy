"""
Query a delimited text file with SQL.

A file is loaded into an in-memory SQLite database and statements are executed
against it. Nothing is ever written back to disk.

    with DataFile("people.csv") as people:
        people.query("select name from people.csv where age > 40")

``query()`` does the same for a single statement, opening the file named in its
``from`` clause.
"""

from __future__ import annotations

import csv
import os
import re
import sqlite3
from dataclasses import dataclass

__all__ = ["DataFile", "DatapyError", "Result", "query"]


class DatapyError(Exception):
    """Raised for any problem with a statement or the file it queries."""


@dataclass
class Result:
    """Rows returned by a query. Each row can be indexed by position or column name."""

    columns: list[str]
    rows: list[sqlite3.Row]

    def __iter__(self):
        return iter(self.rows)

    def __len__(self):
        return len(self.rows)


# One pass over a statement: string literals and quoted identifiers are matched
# first so that nothing inside them is mistaken for a from clause or a $N column.
_TOKENS = re.compile(
    r"""
      (?P<from>\bfrom\s+)(?P<file>'[^']*'|"[^"]*"|[^\s;,()]+)
    | (?P<quoted>'(?:[^']|'')*'|"(?:[^"]|"")*")
    | \$(?P<position>\d+)
    """,
    re.IGNORECASE | re.VERBOSE,
)

_INTEGER = re.compile(r"[+-]?(?:0|[1-9]\d*)")
_REAL = re.compile(r"[+-]?(?:(?:0|[1-9]\d*)(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?")
_INT64_LIMIT = 2**63

_READ_ONLY_ACTIONS = {
    sqlite3.SQLITE_SELECT,
    sqlite3.SQLITE_READ,
    sqlite3.SQLITE_FUNCTION,
    getattr(sqlite3, "SQLITE_RECURSIVE", 33),
}


class DataFile:
    """A delimited text file opened for querying. Use it in a ``with`` block.

    The file is read once when opened, so any number of queries can be run
    without touching the disk again. Columns can be referenced by header name,
    or by position as ``$1``, ``$2``... When ``header`` is False the first line
    is treated as data and columns are only available by position.
    """

    def __init__(self, path, *, header: bool = True, delimiter: str = ","):
        self.path = os.fspath(path)
        self.columns, rows = _read_file(self.path, header=header, delimiter=delimiter)
        self._conn = sqlite3.connect(":memory:")
        try:
            _load(self._conn, self.path, self.columns, rows)
        except BaseException:
            self.close()
            raise
        self._conn.row_factory = sqlite3.Row
        self._conn.set_authorizer(_authorize)

    def __enter__(self) -> DataFile:
        return self

    def __exit__(self, *_) -> None:
        self.close()

    def __repr__(self) -> str:
        return f"DataFile({self.path!r})"

    @property
    def closed(self) -> bool:
        return self._conn is None

    def close(self) -> None:
        """Release the loaded data. Closing twice is harmless."""
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    def query(self, statement: str) -> Result:
        """Run a select statement against this file.

        The from clause may name the file by the path it was opened with, by
        its file name (``people.csv``) or by its name without the extension
        (``people``).
        """
        if self.closed:
            raise DatapyError(f"{self.path} is closed")
        statement = _clean(statement)
        for name in _find_files(statement):
            if not self._is_named(name):
                raise DatapyError(
                    f"the query names {name}, but the open file is {self.path}"
                )
        sql = _rewrite(statement, self.path, self.columns)
        try:
            cursor = self._conn.execute(sql)
            fetched = cursor.fetchall()
        except (sqlite3.Error, sqlite3.Warning) as error:
            raise DatapyError(_explain(error)) from error
        return Result([d[0] for d in cursor.description or ()], fetched)

    def _is_named(self, name: str) -> bool:
        file_name = os.path.basename(self.path)
        return name in (
            self.path,
            file_name,
            os.path.splitext(file_name)[0],
        ) or os.path.abspath(name) == os.path.abspath(self.path)


def query(statement: str, *, header: bool = True, delimiter: str = ",") -> Result:
    """Run one select statement against the file named in its from clause."""
    statement = _clean(statement)
    files = _find_files(statement)
    if len(files) > 1:
        raise DatapyError(
            "only one file can be queried at a time, found: " + ", ".join(sorted(files))
        )
    with DataFile(files.pop(), header=header, delimiter=delimiter) as data:
        return data.query(statement)


def _clean(statement: str) -> str:
    statement = statement.strip().rstrip(";").strip()
    if not statement:
        raise DatapyError("no query given")
    return statement


def _authorize(action, *_):
    return sqlite3.SQLITE_OK if action in _READ_ONLY_ACTIONS else sqlite3.SQLITE_DENY


def _explain(error: Exception) -> str:
    message = str(error)
    if "not authorized" in message or "prohibited" in message:
        return "only select statements are supported"
    if "one statement at a time" in message:
        return "only one statement can be run at a time"
    if message.startswith("no such table"):
        return f"only one file can be queried at a time ({message})"
    return message


def _unquote(token: str) -> str:
    if len(token) >= 2 and token[0] == token[-1] and token[0] in "'\"":
        return token[1:-1]
    return token


def _quote(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _find_files(statement: str) -> set[str]:
    files = {
        _unquote(m.group("file"))
        for m in _TOKENS.finditer(statement)
        if m.group("file")
    }
    if not files:
        raise DatapyError("no file found: expected 'from <file>' in the query")
    return files


def _rewrite(statement: str, path: str, columns: list[str]) -> str:
    """Point every from clause at the loaded table and turn $N into column names."""

    def replace(match: re.Match) -> str:
        if match.group("file"):
            return match.group("from") + _quote(path)
        if match.group("position"):
            position = int(match.group("position"))
            if not 1 <= position <= len(columns):
                raise DatapyError(
                    f"${position} is out of range: {path} has {len(columns)} column(s)"
                )
            return _quote(columns[position - 1])
        return match.group(0)

    return _TOKENS.sub(replace, statement)


def _read_file(
    path: str, *, header: bool, delimiter: str
) -> tuple[list[str], list[list]]:
    if len(delimiter) != 1:
        raise DatapyError(f"delimiter must be a single character, got {delimiter!r}")
    try:
        with open(path, newline="", encoding="utf-8-sig") as handle:
            lines = [
                row
                for row in csv.reader(
                    handle, delimiter=delimiter, skipinitialspace=True
                )
                if row
            ]
    except OSError as error:
        raise DatapyError(f"cannot read {path}: {error.strerror or error}") from error
    except (csv.Error, UnicodeDecodeError) as error:
        raise DatapyError(f"cannot parse {path}: {error}") from error

    if not lines:
        raise DatapyError(f"{path} is empty")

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


def _convert(values: list) -> tuple[str, list]:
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


def _load(
    conn: sqlite3.Connection, path: str, columns: list[str], rows: list[list]
) -> None:
    converted = [_convert([row[i] for row in rows]) for i in range(len(columns))]
    definitions = ", ".join(
        f"{_quote(name)} {kind}" for name, (kind, _) in zip(columns, converted)
    )
    conn.execute(f"create table {_quote(path)} ({definitions})")
    placeholders = ", ".join("?" * len(columns))
    conn.executemany(
        f"insert into {_quote(path)} values ({placeholders})",
        zip(*(values for _, values in converted)),
    )
