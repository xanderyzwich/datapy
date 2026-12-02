"""
Query delimited text files with SQL.

This package is the entry point for Python code. Everything a script needs is
importable from here; modules whose names start with an underscore are
internal and may change without notice.

    import datapy

    with datapy.open("people.csv") as people:
        people.query("select name from people.csv where age > 40")

The command line entry point is `datapy.cli`, which uses only the names
exported here.
"""

__version__ = "0.3.0"

from datapy._datafile import DataFile, Result, Stream, query, stream
from datapy._errors import DatapyError
from datapy._schema import Schema, schema_of

# Tracebacks and reprs show the public name, not the internal module.
for _public in (DataFile, DatapyError, Result, Schema, Stream, schema_of):
    _public.__module__ = __name__
del _public


def open(
    path,
    *,
    header: bool | None = None,
    delimiter: str | None = None,
    text=(),
    skip_bad_rows: bool = False,
    schema=None,
    typed: bool | None = None,
) -> DataFile:
    """Open a file for querying. Use it in a `with` block.

    Returns a `DataFile`; see that class for what `header`, `delimiter`,
    `text`, `skip_bad_rows`, `schema` and `typed` mean.
    """
    return DataFile(
        path,
        header=header,
        delimiter=delimiter,
        text=text,
        skip_bad_rows=skip_bad_rows,
        schema=schema,
        typed=typed,
    )


# "open" is left out so that `from datapy import *` does not shadow the builtin.
__all__ = [
    "DataFile",
    "DatapyError",
    "Result",
    "Schema",
    "Stream",
    "query",
    "schema_of",
    "stream",
    "__version__",
]
