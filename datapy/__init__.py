"""An intuitive lightweight file based database and query tool."""

__version__ = "0.2.0"

from datapy.engine import DataFile, DatapyError, Result, query

#: ``with datapy.open("people.csv") as people: ...``
open = DataFile

# "open" is left out so that ``from datapy import *`` does not shadow the builtin.
__all__ = ["DataFile", "DatapyError", "Result", "query", "__version__"]
