"""A saved description of a data file: its columns, their types, and its layout."""

from __future__ import annotations

import json
import os
import sys

from datapy._errors import DatapyError
from datapy._reader import Source

#: The column types a schema can declare.
TYPES = ("text", "integer", "decimal")

_FROM_SAMPLE = {
    "TEXT": "text",
    "INTEGER": "integer",
    "BIG": "integer",
    "REAL": "decimal",
    "PRECISE": "decimal",
}
_KEYS = ("delimiter", "header", "columns")


class Schema:
    """A description of a data file: its columns, their types, and its layout.

    Make one from a file with `datapy.schema_of()`, load a saved one with
    `Schema.load()`, or write one by hand. Pass it as `schema=` to
    `datapy.open()`, `datapy.query()` or `datapy.stream()` to read a file
    with these types instead of guessing them from its first rows.

    - `columns`: the column names and their types, in order, as a dict or a
      list of `(name, type)` pairs. A type is `"text"`, `"integer"` (a whole
      number of any size) or `"decimal"`.
    - `delimiter`: the single character that separates fields.
    - `header`: whether the first line of the file holds the column names.
      When false the names here are given to the columns in order.

    Saved as JSON:

        {
          "delimiter": ",",
          "header": true,
          "columns": [
            {"name": "id", "type": "integer"},
            {"name": "amount", "type": "decimal"}
          ]
        }
    """

    def __init__(self, columns, *, delimiter: str = ",", header: bool = True):
        pairs = list(columns.items() if isinstance(columns, dict) else columns)
        if not pairs:
            raise DatapyError("a schema needs at least one column")
        seen = set()
        for pair in pairs:
            if not (isinstance(pair, (tuple, list)) and len(pair) == 2):
                raise DatapyError(f"a column must be a name and a type, got {pair!r}")
            name, kind = pair
            if not isinstance(name, str) or not name.strip():
                raise DatapyError(f"a column name must be text, got {name!r}")
            if name.lower() in seen:
                raise DatapyError(f"the schema has more than one column named {name!r}")
            seen.add(name.lower())
            if kind not in TYPES:
                raise DatapyError(
                    f"column {name!r} has type {kind!r}; "
                    f"the types are {', '.join(TYPES)}"
                )
        if not isinstance(delimiter, str) or len(delimiter) != 1:
            raise DatapyError(
                f"delimiter must be a single character, got {delimiter!r}"
            )
        if not isinstance(header, bool):
            raise DatapyError(f"header must be true or false, got {header!r}")
        self.columns = dict(pairs)
        self.delimiter = delimiter
        self.header = header

    def __repr__(self) -> str:
        return (
            f"Schema({self.columns!r}, delimiter={self.delimiter!r}, "
            f"header={self.header!r})"
        )

    def __eq__(self, other) -> bool:
        if not isinstance(other, Schema):
            return NotImplemented
        return self.to_dict() == other.to_dict()

    @classmethod
    def from_dict(cls, data: dict) -> Schema:
        """Make a schema from a dict shaped like the saved JSON."""
        if not isinstance(data, dict):
            raise DatapyError("a schema must be a JSON object")
        unknown = sorted(set(data) - set(_KEYS))
        if unknown:
            raise DatapyError(
                f"unknown key {unknown[0]!r} in schema; "
                f"the keys are {', '.join(_KEYS)}"
            )
        columns = data.get("columns")
        if not isinstance(columns, list):
            raise DatapyError('a schema needs a list of "columns"')
        pairs = []
        for column in columns:
            if not isinstance(column, dict) or set(column) != {"name", "type"}:
                raise DatapyError(
                    f'each column needs exactly a "name" and a "type", got {column!r}'
                )
            pairs.append((column["name"], column["type"]))
        return cls(
            pairs,
            delimiter=data.get("delimiter", ","),
            header=data.get("header", True),
        )

    @classmethod
    def load(cls, path) -> Schema:
        """Read a schema saved as JSON."""
        path = os.fspath(path)
        try:
            with open(path, encoding="utf-8") as file:
                data = json.load(file)
        except OSError as error:
            raise DatapyError(
                f"cannot read schema {path}: {error.strerror or error}"
            ) from error
        except ValueError as error:
            raise DatapyError(f"{path} is not valid JSON: {error}") from error
        try:
            return cls.from_dict(data)
        except DatapyError as error:
            raise DatapyError(f"{path}: {error}") from None

    def to_dict(self) -> dict:
        """The schema as a dict shaped like the saved JSON."""
        return {
            "delimiter": self.delimiter,
            "header": self.header,
            "columns": [
                {"name": name, "type": kind} for name, kind in self.columns.items()
            ],
        }

    def to_json(self) -> str:
        """The schema as JSON text, one column to a line."""
        columns = ",\n".join(
            f"    {json.dumps(column, ensure_ascii=False)}"
            for column in self.to_dict()["columns"]
        )
        return (
            "{\n"
            f'  "delimiter": {json.dumps(self.delimiter)},\n'
            f'  "header": {json.dumps(self.header)},\n'
            f'  "columns": [\n{columns}\n  ]\n'
            "}\n"
        )

    def save(self, path, *, force: bool = False) -> None:
        """Save the schema as JSON. `"-"` writes it to standard output.

        An existing file is not replaced unless `force` is true.
        """
        path = os.fspath(path)
        if path == "-":
            sys.stdout.write(self.to_json())
            return
        try:
            with open(path, "w" if force else "x", encoding="utf-8") as file:
                file.write(self.to_json())
        except FileExistsError:
            raise DatapyError(
                f"{path} already exists; use force to replace it"
            ) from None
        except OSError as error:
            raise DatapyError(
                f"cannot write {path}: {error.strerror or error}"
            ) from error


def schema_of(path, *, header: bool = True, delimiter: str = ",", text=()) -> Schema:
    """Describe a data file as a `Schema`, from its first 1,000 rows.

    A column is `integer` or `decimal` when every value there is one, and
    `text` otherwise. `header`, `delimiter` and `text` mean the same as for
    `datapy.open()`; `text` columns are described as text.

    Save the result with `save()` to reuse it, and edit it where the first
    rows were not typical.
    """
    source = Source(os.fspath(path), header=header, delimiter=delimiter, text=text)
    try:
        return Schema(
            [
                (name, _FROM_SAMPLE[kind])
                for name, kind in zip(source.columns, source.types)
            ],
            delimiter=delimiter,
            header=header,
        )
    finally:
        source.close()


def as_schema(value) -> Schema | None:
    """Accept a schema as a `Schema`, a dict, or the path of a saved one."""
    if value is None or isinstance(value, Schema):
        return value
    if isinstance(value, dict):
        return Schema.from_dict(value)
    if isinstance(value, (str, os.PathLike)):
        return Schema.load(value)
    raise DatapyError(
        f"schema must be a Schema, a dict or a file name, got {type(value).__name__}"
    )
