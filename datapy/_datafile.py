"""The DataFile class: a file loaded into an in-memory SQLite database."""

from __future__ import annotations

import os
import sqlite3
from dataclasses import dataclass

from datapy._errors import DatapyError
from datapy._reader import convert, read_file
from datapy._statement import clean, find_files, quote, rewrite

_READ_ONLY_ACTIONS = {
    sqlite3.SQLITE_SELECT,
    sqlite3.SQLITE_READ,
    sqlite3.SQLITE_FUNCTION,
    getattr(sqlite3, "SQLITE_RECURSIVE", 33),
}


@dataclass
class Result:
    """The rows returned by a query.

    Iterate over it to get the rows, or use `len()` for the row count. Each
    row can be indexed by position (`row[0]`) or by column name
    (`row["name"]`).

    - `columns`: the column names, in order.
    - `rows`: the rows, as a list.
    """

    columns: list[str]
    rows: list[sqlite3.Row]

    def __iter__(self):
        return iter(self.rows)

    def __len__(self):
        return len(self.rows)


class DataFile:
    """A delimited text file opened for querying.

    Usually created with `datapy.open()` in a `with` block. The file is read
    once when opened, so any number of queries can be run without touching the
    disk again. The file itself is never modified.

    - `path`: the file to open, or `"-"` to read standard input.
    - `header`: when true (the default) the first line holds the column
      names. When false the first line is data and columns are only available
      by position, as `$1`, `$2`...
    - `delimiter`: the single character that separates fields.

    Attributes:

    - `path`: the path the file was opened with.
    - `columns`: the column names, in order.
    - `closed`: true once the file has been closed.
    """

    def __init__(self, path, *, header: bool = True, delimiter: str = ","):
        self.path = os.fspath(path)
        self.columns, rows = read_file(self.path, header=header, delimiter=delimiter)
        self._conn = sqlite3.connect(":memory:")
        try:
            self._load(rows)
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
        """Release the loaded data.

        Called automatically at the end of a `with` block. Closing twice is
        harmless; querying a closed file raises `DatapyError`.
        """
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    def query(self, statement: str) -> Result:
        """Run a select statement against this file and return a `Result`.

        Columns can be referenced by header name or by position (`$1` is the
        first column). The `from` clause may name the file by the path it was
        opened with, by its file name (`people.csv`) or by its name without
        the extension (`people`).
        """
        if self.closed:
            raise DatapyError(f"{self.path} is closed")
        statement = clean(statement)
        for name in find_files(statement):
            if not self._is_named(name):
                raise DatapyError(
                    f"the query names {name}, but the open file is {self.path}"
                )
        sql = rewrite(statement, self.path, self.columns)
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

    def _load(self, rows: list[list]) -> None:
        converted = [
            convert([row[i] for row in rows]) for i in range(len(self.columns))
        ]
        definitions = ", ".join(
            f"{quote(name)} {kind}" for name, (kind, _) in zip(self.columns, converted)
        )
        self._conn.execute(f"create table {quote(self.path)} ({definitions})")
        placeholders = ", ".join("?" * len(self.columns))
        self._conn.executemany(
            f"insert into {quote(self.path)} values ({placeholders})",
            zip(*(values for _, values in converted)),
        )


def query(statement: str, *, header: bool = True, delimiter: str = ",") -> Result:
    """Run one select statement against the file named in its `from` clause.

    A shortcut for opening the file, running a single query and closing it.
    `header` and `delimiter` mean the same as for `datapy.open()`.
    """
    statement = clean(statement)
    files = find_files(statement)
    if len(files) > 1:
        raise DatapyError(
            "only one file can be queried at a time, found: " + ", ".join(sorted(files))
        )
    with DataFile(files.pop(), header=header, delimiter=delimiter) as data:
        return data.query(statement)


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
