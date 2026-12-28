"""Run statements against a file, a batch at a time or from a temporary database."""

from __future__ import annotations

import decimal
import itertools
import os
import sqlite3
from dataclasses import dataclass, field

from datapy._errors import DatapyError
from datapy._reader import (
    BIG,
    DECIMAL_ORDER,
    NUMBER_ORDER,
    PRECISE,
    Source,
    compare_decimals,
    compare_numbers,
    is_number,
)
from datapy._schema import as_schema
from datapy._statement import (
    ROW_FUNCTIONS,
    clean,
    find_files,
    quote,
    rewrite,
    split_row_wise,
    text_column,
)

#: Rows held in memory at once when a statement is run a batch at a time.
BATCH_ROWS = 10_000
FIRST_BATCH_ROWS = 100

# Declared types that tell sqlite3 to hand a column back as a Python number.
# Each keeps TEXT affinity (it contains "TEXT" and not "INT"), so SQLite
# stores the value exactly as written, and only the conversion is typed.
_AS_INT = "DATAPY_TEXT_WHOLE"
_AS_DECIMAL = "DATAPY_TEXT_DECIMAL"


def _to_int(value: bytes):
    try:
        return int(value)
    except ValueError:
        return None  # not a number: empty, as when it is compared


def _to_decimal(value: bytes):
    try:
        return decimal.Decimal(value.decode())
    except decimal.InvalidOperation:
        return None


sqlite3.register_converter(_AS_INT, _to_int)
sqlite3.register_converter(_AS_DECIMAL, _to_decimal)

_READ_ONLY_ACTIONS = {
    sqlite3.SQLITE_SELECT,
    sqlite3.SQLITE_READ,
    sqlite3.SQLITE_FUNCTION,
    getattr(sqlite3, "SQLITE_RECURSIVE", 33),
}


@dataclass
class Result:
    """The rows returned by a query, all held in memory.

    Iterate over it to get the rows, or use `len()` for the row count. Each
    row can be indexed by position (`row[0]`) or by column name
    (`row["name"]`).

    A column of the file comes back as a string, exactly as it is written
    there, or `None` where the field is empty. A value that was worked out,
    such as `age + 1` or `count(*)`, is a number.

    - `columns`: the column names, in order.
    - `rows`: the rows, as a list.
    - `unfit`: values in a numeric column that are not numbers, counted by
      column (see `Stream.unfit`).
    """

    columns: list[str]
    rows: list[sqlite3.Row]
    unfit: dict[str, int] = field(default_factory=dict)

    def __iter__(self):
        return iter(self.rows)

    def __len__(self):
        return len(self.rows)


class Stream:
    """The rows of a query, produced one at a time as you iterate.

    Unlike a `Result` it can be iterated only once and has no length, but it
    never holds more than a batch of rows in memory. Use it in a `with` block,
    or call `close()`, if you stop before the last row.

    - `columns`: the column names, in order.
    - `streamed`: true when the file is being read as you iterate; false when
      the statement needed the whole file to be loaded first (sorting,
      grouping, counting and the like).
    - `line_ending`: how lines end in the file, taken from its first line:
      `"\\n"`, `"\\r\\n"` (Windows) or `"\\r"`. Write the rows out with
      it to keep the file's own convention.
    - `skipped`: with `skip_bad_rows`, how many rows have been left out so
      far for having the wrong number of fields. Final once the last row has
      been read.
    - `unfit`: values in a numeric column that are not numbers (an `N/A`
      after the first 1,000 rows, say), counted by column. They are treated
      as empty when comparing, sorting and calculating, but still returned as
      written. Only columns the statement compares or calculates with are
      checked. Final once the last row has been read.
    """

    def __init__(
        self, columns: list[str], rows, close, source, table, *, streamed: bool
    ):
        self.columns = columns
        self.streamed = streamed
        self._source = source
        self._table = table
        self._rows = rows
        self._close = close

    @property
    def skipped(self) -> int:
        return self._source.skipped

    @property
    def line_ending(self) -> str:
        return self._source.line_ending

    @property
    def unfit(self) -> dict[str, int]:
        return dict(self._table.unfit)

    def __iter__(self) -> Stream:
        return self

    def __next__(self) -> sqlite3.Row:
        try:
            return next(self._rows)
        except BaseException:
            self.close()
            raise

    def __enter__(self) -> Stream:
        return self

    def __exit__(self, *_) -> None:
        self.close()

    def close(self) -> None:
        """Stop reading and release the file. Closing twice is harmless."""
        close, self._close = self._close, None
        self._rows = iter(())
        if close is not None:
            close()


class _Table:
    """A SQLite table shaped like a data file, readable but not writable by queries.

    `layout` says how each numeric column is stored (see `rewrite`). One that
    is both returned and compared is stored twice, so the value can be handed
    back exactly as it is in the file.

    In the number form of a column, a value that is not a number is made
    empty, so it cannot match a comparison or sort among the numbers, and is
    counted in `unfit`. The text form keeps it as written.
    """

    def __init__(
        self, database: str, source: Source, layout: dict[str, str], typed: bool
    ):
        self.name = quote(source.path)
        self._locked = False
        self.functions = set()
        self.selects = 0
        # With `typed`, the text form of a numeric column is declared with a
        # type that sqlite3 converts on the way out. Only a column selected on
        # its own has a declared type, so worked-out values are untouched.
        self.conn = sqlite3.connect(
            database, detect_types=sqlite3.PARSE_DECLTYPES if typed else 0
        )
        self.conn.create_collation(NUMBER_ORDER, compare_numbers)
        self.conn.create_collation(DECIMAL_ORDER, compare_decimals)
        self.conn.create_function("datapy_is_number", 1, is_number, deterministic=True)
        self.conn.execute("pragma journal_mode = off")
        self.conn.execute("pragma synchronous = off")
        # An empty field is null in every column. A number is converted by
        # SQLite itself, and a numeric field of only spaces is empty too.
        definitions, values, copies = [], [], []
        #: SQL that empties the values of a number column that are not numbers.
        self._not_numbers = {}
        self.unfit = {}
        as_written = {}  # the declared type of each numeric column's text form
        for index, (name, kind) in enumerate(zip(source.columns, source.types)):
            stored = "text" if kind == "TEXT" else layout.get(name, "text")
            column = quote(name)
            if kind != "TEXT":
                as_written[name] = (
                    "TEXT"
                    if not typed
                    else _AS_DECIMAL if kind in ("REAL", PRECISE) else _AS_INT
                )
            if stored == "text":
                definitions.append(f"{column} {as_written.get(name, 'TEXT')}")
                values.append("nullif(?, '')")
            elif kind in (BIG, PRECISE):
                # Too large for SQLite to hold as a number without rounding:
                # kept as text and compared, exactly, by a collation.
                order = NUMBER_ORDER if kind == BIG else DECIMAL_ORDER
                definitions.append(f"{column} TEXT COLLATE {order}")
                values.append("nullif(trim(?), '')")
                self._not_numbers[name] = f"not datapy_is_number({column})"
            else:
                # SQLite stores a value it cannot read as a number as text.
                definitions.append(f"{column} {kind}")
                values.append("nullif(trim(?), '')")
                self._not_numbers[name] = f"typeof({column}) = 'text'"
            if stored == "both":
                copies.append((index, name))
        for index, name in copies:
            copy = quote(text_column(name, source.columns))
            definitions.append(f"{copy} {as_written[name]}")
            values.append("nullif(?, '')")
        self._copied = [index for index, _ in copies]
        self.conn.execute(f"create table {self.name} ({', '.join(definitions)})")
        self._insert = f"insert into {self.name} values ({', '.join(values)})"
        self.conn.commit()
        self.conn.row_factory = sqlite3.Row
        self.conn.set_authorizer(self._authorize)
        self._locked = True

    def _authorize(self, action, _first, second, *_):
        if not self._locked:
            return sqlite3.SQLITE_OK
        if action == sqlite3.SQLITE_SELECT:
            self.selects += 1
        elif action == sqlite3.SQLITE_FUNCTION:
            self.functions.add((second or "").lower())
        return (
            sqlite3.SQLITE_OK if action in _READ_ONLY_ACTIONS else sqlite3.SQLITE_DENY
        )

    def fill(self, rows, *, replace: bool = False) -> None:
        self._locked = False
        try:
            if replace:
                self.conn.execute(f"delete from {self.name}")
            if self._copied:
                copied = self._copied
                rows = (row + [row[index] for index in copied] for row in rows)
            self.conn.executemany(self._insert, rows)
            for name, condition in self._not_numbers.items():
                emptied = self.conn.execute(
                    f"update {self.name} set {quote(name)} = null where {condition}"
                ).rowcount
                if emptied:
                    self.unfit[name] = self.unfit.get(name, 0) + emptied
            self.conn.commit()
        finally:
            self._locked = True

    def execute(self, sql: str) -> sqlite3.Cursor:
        self.functions.clear()
        self.selects = 0
        try:
            return self.conn.execute(sql)
        except (sqlite3.Error, sqlite3.Warning) as error:
            raise DatapyError(_explain(error)) from error

    def close(self) -> None:
        self.conn.close()


def _explain(error: Exception) -> str:
    message = str(error)
    if any(
        phrase in message
        for phrase in ("not authorized", "prohibited", "authorization denied")
    ):
        return "only select statements are supported"
    if "one statement at a time" in message:
        return "only one statement can be run at a time"
    if message.startswith("no such table"):
        return f"only one file can be queried at a time ({message})"
    return message


def _names(cursor: sqlite3.Cursor) -> list[str]:
    return [d[0] for d in cursor.description or ()]


def _fetch(cursor: sqlite3.Cursor):
    try:
        yield from cursor
    except (sqlite3.Error, sqlite3.Warning) as error:
        raise DatapyError(_explain(error)) from error


def _open_source(
    path: str, *, header, delimiter, text, skip_bad_rows, schema
) -> Source:
    """Open a file, with options given here taking precedence over a schema's."""
    schema = as_schema(schema)
    if header is None:
        header = schema.header if schema else True
    if delimiter is None:
        delimiter = schema.delimiter if schema else ","
    return Source(
        path,
        header=header,
        delimiter=delimiter,
        text=text,
        skip_bad_rows=skip_bad_rows,
        declared=schema.columns if schema else None,
    )


def _typed(typed: bool | None, schema) -> bool:
    return schema is not None if typed is None else typed


class DataFile:
    """A delimited text file opened for querying.

    Usually created with `datapy.open()` in a `with` block. The file is read
    once when opened, into a temporary database on disk rather than into
    memory, so any number of queries can then be run against it, including
    ones that sort, group or count. The file itself is never modified.

    - `path`: the file to open, or `"-"` to read standard input.
    - `header`: when true (the default) the first line holds the column
      names. When false the first line is data and columns are only available
      by position, as `$1`, `$2`...
    - `delimiter`: the single character that separates fields; `","` by
      default.
    - `text`: columns to compare as text even if their values look like numbers,
      given by name or position: `text=["zip", "$4"]`.
    - `skip_bad_rows`: a row must have exactly one field per column. By
      default any other row raises `DatapyError`; when this is true such rows
      are left out and counted in `skipped`.
    - `schema`: a `Schema`, a dict shaped like one, or the file name of a
      saved one. The file is read with its column types instead of guessing
      them, and with its delimiter and header unless `delimiter` or `header`
      is given. The file's columns must be the schema's, in any order.
    - `typed`: return a numeric column selected on its own as a Python
      number: `int` for whole numbers, `decimal.Decimal` for decimals, which
      keeps the written form (`Decimal("10.50")`). A value that is not a
      number comes back as `None`. On by default with a schema; without one,
      the types are guessed from the first 1,000 rows. Values worked out by
      the statement, such as `sum(amount)`, are as SQLite computes them.

    Without a schema, a column is compared as a number when every value in
    the first 1,000 rows is one. Use `text` for a column that only looks
    numeric at the start. Either way, its values are returned as they are
    written in the file.

    Attributes:

    - `path`: the path the file was opened with.
    - `columns`: the column names, in order.
    - `skipped`: how many rows were left out by `skip_bad_rows`.
    - `unfit`: values in a numeric column that are not numbers, counted by
      column. They are treated as empty when comparing, sorting and
      calculating, but still returned as written.
    - `closed`: true once the file has been closed.
    """

    def __init__(
        self,
        path,
        *,
        header: bool | None = None,
        delimiter: str | None = None,
        text=(),
        skip_bad_rows: bool = False,
        schema=None,
        typed: bool | None = None,
    ):
        source = _open_source(
            os.fspath(path),
            header=header,
            delimiter=delimiter,
            text=text,
            skip_bad_rows=skip_bad_rows,
            schema=schema,
        )
        self._load(source, typed=_typed(typed, schema))

    @classmethod
    def _from_source(
        cls, source: Source, layout: dict[str, str], typed: bool
    ) -> DataFile:
        data = cls.__new__(cls)
        data._load(source, layout, typed)
        return data

    def _load(
        self, source: Source, layout: dict[str, str] | None = None, typed=False
    ) -> None:
        self.path = source.path
        self.columns = source.columns
        self._source = source
        self._numeric = source.numeric
        # The statements are not known yet, so every numeric column is kept
        # both as a number and as it is in the file.
        self._layout = layout or {name: "both" for name in self._numeric}
        self._table = None
        self._unfit = {}
        try:
            # An empty name is a private database in a temporary file: SQLite
            # keeps a small cache in memory and spills the rest to disk.
            self._table = _Table("", source, self._layout, typed)
            self._unfit = self._table.unfit
            self._table.fill(source.rows())
        except BaseException:
            self.close()
            raise
        finally:
            source.close()

    def __enter__(self) -> DataFile:
        return self

    def __exit__(self, *_) -> None:
        self.close()

    def __repr__(self) -> str:
        return f"DataFile({self.path!r})"

    @property
    def skipped(self) -> int:
        return self._source.skipped

    @property
    def unfit(self) -> dict[str, int]:
        return dict(self._unfit)

    @property
    def closed(self) -> bool:
        return self._table is None

    def close(self) -> None:
        """Release the loaded data.

        Called automatically at the end of a `with` block. Closing twice is
        harmless; querying a closed file raises `DatapyError`.
        """
        if self._table is not None:
            self._table.close()
            self._table = None

    def query(self, statement: str) -> Result:
        """Run a select statement against this file and return a `Result`.

        Columns can be referenced by header name or by position (`$1` is the
        first column). The `from` clause may name the file by the path it was
        opened with, by its file name (`people.csv`) or by its name without
        the extension (`people`).

        The whole result is held in memory. For a result too large for that,
        use `stream()`.
        """
        rows = self.stream(statement)
        return Result(rows.columns, list(rows), rows.unfit)

    def stream(self, statement: str) -> Stream:
        """Run a select statement and return a `Stream` of its rows.

        Takes the same statements as `query()`, but hands the rows over one
        at a time instead of collecting them.
        """
        if self.closed:
            raise DatapyError(f"{self.path} is closed")
        statement = clean(statement)
        for name in find_files(statement):
            if not self._is_named(name):
                raise DatapyError(
                    f"the query names {name}, but the open file is {self.path}"
                )
        rewritten = rewrite(
            statement, self.path, self.columns, self._numeric, self._layout
        )
        return self._run(rewritten.sql)

    def _run(self, sql: str, close=None) -> Stream:
        cursor = self._table.execute(sql)
        return Stream(
            _names(cursor),
            _fetch(cursor),
            close,
            self._source,
            self._table,
            streamed=False,
        )

    def _is_named(self, name: str) -> bool:
        file_name = os.path.basename(self.path)
        return name in (
            self.path,
            file_name,
            os.path.splitext(file_name)[0],
        ) or os.path.abspath(name) == os.path.abspath(self.path)


def _batches(table: _Table, source: Source, sql: str, limit):
    """Run a row-by-row statement over the file one batch of rows at a time.

    Batches start small, so the first rows come out quickly and a small
    `limit` reads very little, then grow to `BATCH_ROWS`.
    """
    rows = source.rows()
    remaining = limit
    size = min(FIRST_BATCH_ROWS, BATCH_ROWS)
    while remaining is None or remaining > 0:
        batch, failure = [], None
        try:
            for row in itertools.islice(rows, size):
                batch.append(row)
        except DatapyError as error:
            failure = error  # report it only after the rows before it
        if batch:
            table.fill(batch, replace=True)
            for row in _fetch(table.execute(sql)):
                yield row
                if remaining is not None:
                    remaining -= 1
                    if remaining == 0:
                        return
        if failure is not None:
            raise failure
        if len(batch) < size:
            return
        size = min(size * 10, BATCH_ROWS)


def stream(
    statement: str,
    *,
    header: bool | None = None,
    delimiter: str | None = None,
    text=(),
    skip_bad_rows: bool = False,
    schema=None,
    typed: bool | None = None,
) -> Stream:
    """Run one select statement and return a `Stream` of its rows.

    The file named in the `from` clause is read as you iterate, so a statement
    that only picks columns and filters rows (`select`, `where`, `limit`)
    runs in a small, fixed amount of memory however large the file is, and
    stops reading as soon as you stop iterating. A statement that needs every
    row first (`order by`, `group by`, `count(*)`, a subquery...) is loaded
    into a temporary database on disk and then streamed from there.

    `header`, `delimiter`, `text`, `skip_bad_rows`, `schema` and `typed` mean
    the same as for `datapy.open()`.
    """
    statement = clean(statement)
    files = find_files(statement)
    if len(files) > 1:
        raise DatapyError(
            "only one file can be queried at a time, found: " + ", ".join(sorted(files))
        )
    source = _open_source(
        files.pop(),
        header=header,
        delimiter=delimiter,
        text=text,
        skip_bad_rows=skip_bad_rows,
        schema=schema,
    )
    table = None
    typed = _typed(typed, schema)
    try:
        # Typed values are converted from the text form, so a typed statement
        # keeps both forms of every numeric column.
        both = {name: "both" for name in source.numeric} if typed else None
        sql, layout = rewrite(
            statement, source.path, source.columns, source.numeric, both
        )
        split = split_row_wise(sql)
        if split is not None:
            # Compiling against the empty table reports syntax errors before
            # any data is read, and tells us what the statement uses.
            table = _Table(":memory:", source, layout, typed)
            row_sql, limit = split
            cursor = table.execute(row_sql)
            cursor.fetchall()
            if table.selects == 1 and table.functions <= ROW_FUNCTIONS:

                def close(table=table):
                    table.close()
                    source.close()

                rows = _batches(table, source, row_sql, limit)
                return Stream(_names(cursor), rows, close, source, table, streamed=True)
            table.close()
            table = None
        data = DataFile._from_source(source, layout, typed)
        try:
            return data._run(sql, data.close)
        except BaseException:
            data.close()
            raise
    except BaseException:
        if table is not None:
            table.close()
        source.close()
        raise


def query(
    statement: str,
    *,
    header: bool | None = None,
    delimiter: str | None = None,
    text=(),
    skip_bad_rows: bool = False,
    schema=None,
    typed: bool | None = None,
) -> Result:
    """Run one select statement against the file named in its `from` clause.

    A shortcut for opening the file, running a single query and closing it.
    The whole result is held in memory; use `datapy.stream()` for large
    results. `header`, `delimiter`, `text`, `skip_bad_rows`, `schema` and
    `typed` mean the same as for `datapy.open()`.
    """
    with stream(
        statement,
        header=header,
        delimiter=delimiter,
        text=text,
        skip_bad_rows=skip_bad_rows,
        schema=schema,
        typed=typed,
    ) as rows:
        return Result(rows.columns, list(rows), rows.unfit)
