"""Find the file a statement names and rewrite the statement for SQLite.

A statement is split into tokens once, and every decision is made from that
list: which file it names, where a `$N` column is, whether it can be run a
row at a time. SQLite still parses and runs the statement; the tokens only
tell strings, quoted names and comments apart from the rest, so that nothing
inside them is mistaken for a keyword.
"""

from __future__ import annotations

import re
from typing import NamedTuple

from datapy._errors import DatapyError


class Token(NamedTuple):
    kind: str  # space, comment, string, name, position, number, word, op, file
    text: str
    start: int  # offset in the statement
    depth: int  # how many brackets the token is inside

    @property
    def word(self) -> str:
        """The lower-cased keyword or identifier, or "" for any other kind."""
        return self.text.lower() if self.kind == "word" else ""


_LEXER = re.compile(
    r"""
      (?P<space>\s+)
    | (?P<comment>--[^\n]*|/\*.*?(?:\*/|\Z))
    | (?P<string>'(?:[^']|'')*')
    | (?P<name>"(?:[^"]|"")*"|`(?:[^`]|``)*`|\[[^\]]*\])
    | (?P<position>\$\d+)
    | (?P<number>(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?)
    | (?P<word>[^\W\d]\w*)
    | (?P<op><>|!=|==|<=|>=|\|\||<<|>>|.)
    """,
    re.VERBOSE | re.DOTALL,
)

# A file name does not have to be quoted, so it is read by its own rule: it
# runs up to the next space, comma, semicolon or bracket.
_FILE = re.compile(r"""'[^']*'|"[^"]*"|[^\s;,()]+""")
_SKIPPED = ("space", "comment")


def tokenize(statement: str) -> list[Token]:
    """Split a statement into tokens. Joining their text gives it back."""
    tokens = []
    position, depth = 0, 0
    previous_word = ""
    expect_file = False
    while position < len(statement):
        match = _LEXER.match(statement, position)
        kind = match.lastgroup
        if expect_file and kind not in _SKIPPED and match.group(0) != "(":
            match = _FILE.match(statement, position)
            kind = "file"
        text = match.group(0)
        if text == ")":
            depth = max(depth - 1, 0)
        tokens.append(Token(kind, text, position, depth))
        if text == "(":
            depth += 1
        position = match.end()
        if kind in _SKIPPED:
            continue
        # "a is distinct from b" compares two values: it is not a from clause.
        expect_file = (
            kind == "word" and text.lower() == "from" and previous_word != "distinct"
        )
        previous_word = text.lower() if kind == "word" else ""
    return tokens


def _significant(tokens: list[Token]) -> list[Token]:
    return [token for token in tokens if token.kind not in _SKIPPED]


def clean(statement: str) -> str:
    statement = statement.strip().rstrip(";").strip()
    if not statement:
        raise DatapyError("no query given")
    return statement


def quote(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _unquote(text: str) -> str:
    if len(text) >= 2 and text[0] == text[-1] and text[0] in "'\"":
        return text[1:-1]
    return text


def find_files(statement: str) -> set[str]:
    """Return every file named in a from clause of the statement."""
    files = {
        _unquote(token.text) for token in tokenize(statement) if token.kind == "file"
    }
    if not files:
        raise DatapyError("no file found: expected 'from <file>' in the query")
    return files


def rewrite(statement: str, table: str, columns: list[str]) -> str:
    """Point every from clause at the loaded table and turn $N into column names."""
    parts = []
    for token in tokenize(statement):
        if token.kind == "file":
            parts.append(quote(table))
        elif token.kind == "position":
            position = int(token.text[1:])
            if not 1 <= position <= len(columns):
                raise DatapyError(
                    f"${position} is out of range: {table} has {len(columns)} column(s)"
                )
            parts.append(quote(columns[position - 1]))
        elif token.kind == "comment":
            parts.append(" ")
        else:
            parts.append(token.text)
    return "".join(parts).strip()


# Any of these means a row's output can depend on other rows, so the whole
# file has to be available. Unquoted column names that happen to match are
# caught too, which only costs speed, never correctness.
_NEEDS_EVERY_ROW = frozenset(
    """distinct order group having limit offset union intersect except over
    window join natural cross with values rowid oid _rowid_""".split()
)
_ROW_IDS = frozenset(["rowid", "oid", "_rowid_"])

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
    tokens = _significant(tokenize(sql))
    limit = None
    if (
        len(tokens) >= 2
        and tokens[-2].word == "limit"
        and tokens[-2].depth == 0
        and tokens[-1].kind == "number"
        and tokens[-1].text.isdigit()
    ):
        sql, limit = sql[: tokens[-2].start].rstrip(), int(tokens[-1].text)
        tokens = tokens[:-2]
    for token in tokens:
        if token.word in _NEEDS_EVERY_ROW:
            return None
        # A quoted name is not a keyword, but "rowid" still means the row id.
        if token.kind == "name" and token.text[1:-1].lower() in _ROW_IDS:
            return None
    return sql, limit
