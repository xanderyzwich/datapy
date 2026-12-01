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

__version__ = "0.2.0"

from datapy._datafile import DataFile, Result, query
from datapy._errors import DatapyError

# Tracebacks and reprs show the public name, not the internal module.
for _public in (DataFile, DatapyError, Result):
    _public.__module__ = __name__
del _public


def open(path, *, header: bool = True, delimiter: str = ",") -> DataFile:
    """Open a file for querying. Use it in a `with` block.

    Returns a `DataFile`; see that class for what `header` and `delimiter`
    mean.
    """
    return DataFile(path, header=header, delimiter=delimiter)


# "open" is left out so that `from datapy import *` does not shadow the builtin.
__all__ = ["DataFile", "DatapyError", "Result", "query", "__version__"]
