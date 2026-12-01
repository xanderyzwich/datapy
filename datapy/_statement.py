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
