"""An intuitive lightweight file based database and query tool."""

__version__ = "0.2.0"

from datapy.engine import DatapyError, Result, query

__all__ = ["DatapyError", "Result", "query", "__version__"]
