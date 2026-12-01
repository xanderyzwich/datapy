"""Find the file a statement names and rewrite the statement for SQLite."""

from __future__ import annotations

import re

from datapy._errors import DatapyError

# One pass over a statement: string literals and quoted identifiers are matched
# so that nothing inside them is mistaken for a from clause or a $N column.
_TOKENS = re.compile(
    r"""
      (?P<from>\bfrom\s+)(?P<file>'[^']*'|"[^"]*"|[^\s;,()]+)
    | (?P<quoted>'(?:[^']|'')*'|"(?:[^"]|"")*")
    | \$(?P<position>\d+)
    """,
    re.IGNORECASE | re.VERBOSE,
)


def clean(statement: str) -> str:
    statement = statement.strip().rstrip(";").strip()
    if not statement:
        raise DatapyError("no query given")
    return statement


def quote(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _unquote(token: str) -> str:
    if len(token) >= 2 and token[0] == token[-1] and token[0] in "'\"":
        return token[1:-1]
    return token


def find_files(statement: str) -> set[str]:
    """Return every file named in a from clause of the statement."""
    files = {
        _unquote(m.group("file"))
        for m in _TOKENS.finditer(statement)
        if m.group("file")
    }
    if not files:
        raise DatapyError("no file found: expected 'from <file>' in the query")
    return files


def rewrite(statement: str, table: str, columns: list[str]) -> str:
    """Point every from clause at the loaded table and turn $N into column names."""

    def replace(match: re.Match) -> str:
        if match.group("file"):
            return match.group("from") + quote(table)
        if match.group("position"):
            position = int(match.group("position"))
            if not 1 <= position <= len(columns):
                raise DatapyError(
                    f"${position} is out of range: {table} has {len(columns)} column(s)"
                )
            return quote(columns[position - 1])
        return match.group(0)

    return _TOKENS.sub(replace, statement)


_QUOTED = re.compile(r"""'(?:[^']|'')*'|"(?:[^"]|"")*\"""")
_TRAILING_LIMIT = re.compile(r"\s+limit\s+(\d+)\s*$", re.IGNORECASE)

# Any of these means a row's output can depend on other rows, so the whole
# file has to be available. Unquoted column names that happen to match are
# caught too, which only costs speed, never correctness.
_NEEDS_EVERY_ROW = re.compile(
    r"""\b(distinct|order|group|having|limit|offset|union|intersect|except|over
    |window|join|natural|cross|with|values|rowid|oid|_rowid_)\b|--|/\*""",
    re.IGNORECASE | re.VERBOSE,
)

#: Functions whose result depends only on the row they are given. A function
#: that is not listed here is assumed to need every row.
ROW_FUNCTIONS = frozenset(
    """abs ceil ceiling char coalesce concat concat_ws date datetime exp floor
    format glob hex ifnull iif instr julianday length like ln log log10 log2
    lower ltrim mod nullif octet_length pow power printf quote replace round
    rtrim sign sqrt strftime substr substring time timediff trim trunc typeof
    unhex unicode unixepoch upper""".split()
)


def split_row_wise(sql: str):
    """Split a trailing `limit N` off a statement that looks row-by-row.

    Returns `(sql_without_limit, limit)` when nothing in the text of the
    statement needs more than one row at a time, or `None` when it must be run
    against the whole file. The caller still has to check which functions and
    subqueries the statement uses.
    """
    limit = None
    match = _TRAILING_LIMIT.search(sql)
    if match:
        sql, limit = sql[: match.start()], int(match.group(1))
    if _NEEDS_EVERY_ROW.search(_QUOTED.sub('""', sql)):
        return None
    return sql, limit
