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
from datapy._reader import needs_exact_decimal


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


# What can come straight before a column that starts a comparison.
_BEFORE_A_CONDITION = frozenset(["where", "and", "or", "not", "when", "having", "on"])
_BLANK_TESTS = {
    "=": "is null",
    "==": "is null",
    "!=": "is not null",
    "<>": "is not null",
}


def _blank_test(tokens: list[Token], index: int) -> str | None:
    """`is null` or `is not null` when tokens[index:] compare a column with ''.

    An empty field is read as null, and null never equals anything, so
    `job = ''` would match nothing. It is read as `job is null` instead.
    """
    if index < 1 or index + 1 >= len(tokens):
        return None
    column, operator, value = tokens[index - 1], tokens[index], tokens[index + 1]
    if operator.text not in _BLANK_TESTS or value.text != "''":
        return None
    if column.kind not in ("word", "name", "position"):
        return None
    before = tokens[index - 2] if index >= 2 else None
    if before is not None and not (
        before.word in _BEFORE_A_CONDITION or before.text in ("(", ",", ".")
    ):
        return None
    return _BLANK_TESTS[operator.text]


_INT64_LIMIT = 2**63


def _too_big(number: str) -> bool:
    """Whether a whole number is too large for SQLite's 64-bit integer."""
    return number.isdigit() and int(number) >= _INT64_LIMIT


class Rewritten(NamedTuple):
    sql: str
    #: How each numeric column has to be stored for this statement: "text",
    #: "number" or "both". See `rewrite`.
    layout: dict[str, str]


def text_column(name: str, columns: list[str]) -> str:
    """The name of the column that holds `name` exactly as it is in the file."""
    taken = {column.lower() for column in columns}
    candidate = f"{name}:text"
    while candidate.lower() in taken:
        candidate += ":"
    return candidate


def _identifier(token: Token) -> str | None:
    """The name a token refers to, lower-cased, if it can be a name at all."""
    if token.kind == "word":
        return token.text.lower()
    if token.kind == "name":
        closing = token.text[-1]
        return token.text[1:-1].replace(closing * 2, closing).lower()
    return None


# Words that can follow a table name, so are not an alias for it.
_AFTER_A_TABLE = frozenset(
    """where group order limit having window union intersect except join inner
    left right full cross natural on using offset""".split()
)
# Keywords that may share a name with a column but are not one where they stand.
_NOT_A_COLUMN = frozenset(
    """where and or not order by group having limit offset asc desc is null in
    like glob between case when then else end as on collate escape nulls first
    last distinct exists cast isnull notnull""".split()
)
_AFTER_A_SORT_TERM = frozenset(
    "asc desc nulls collate limit having order offset".split()
)


class _Select(NamedTuple):
    """The select list and from clause of a plain, top-level select."""

    items: list[list[Token]]
    after: int  # index of the first token after the file and its alias
    table: str  # how the table is referred to: its alias, or its quoted name


def _top_select(tokens: list[Token], table: str) -> _Select | None:
    """Describe the statement if it is one plain select straight from the file.

    Anything else (a union, a select from a subquery, a `with`) returns None.
    """
    if not tokens or tokens[0].word != "select":
        return None
    if any(t.depth == 0 and t.word in ("union", "intersect", "except") for t in tokens):
        return None
    start = 2 if len(tokens) > 1 and tokens[1].word in ("distinct", "all") else 1
    source = None
    for index, token in enumerate(tokens[:-1]):
        if token.depth == 0 and token.word == "from":
            if tokens[index + 1].kind != "file":
                return None  # select from a subquery
            source = index
            break
    if source is None:
        return None
    items, item = [], []
    for token in tokens[start:source]:
        if token.depth == 0 and token.text == ",":
            items.append(item)
            item = []
        else:
            item.append(token)
    items.append(item)
    after = source + 2
    rest = tokens[after:]
    if len(rest) > 1 and rest[0].word == "as":
        return _Select(items, after + 2, rest[1].text)
    if rest and _identifier(rest[0]) and rest[0].word not in _AFTER_A_TABLE:
        return _Select(items, after + 1, rest[0].text)
    return _Select(items, after, quote(table))


def _nested(tokens: list[Token]) -> set[int]:
    """Indexes of the tokens that are inside a subquery."""
    inside = set()
    for index, token in enumerate(tokens[:-1]):
        if token.text == "(" and tokens[index + 1].word in ("select", "with", "values"):
            for inner in range(index + 1, len(tokens)):
                if tokens[inner].text == ")" and tokens[inner].depth == token.depth:
                    break
                inside.add(inner)
    return inside


def rewrite(
    statement: str,
    table: str,
    columns: list[str],
    numeric=(),
    layout: dict[str, str] | None = None,
) -> Rewritten:
    """Turn a statement into SQL for the table the file was loaded into.

    Every from clause is pointed at the table and `$N` becomes a column name.

    `numeric` names the columns to compare as numbers. So that a value comes
    back exactly as it is in the file (`10.50`, not `10.5`), such a column can
    be stored twice: as a number under its own name, and as text under
    `text_column(name)`. A column the statement selects on its own gets the
    text; everything else (`where`, `order by`, arithmetic, functions) gets
    the number. The layout says which form each numeric column needs:

    - "text": the statement only returns it, so it is stored as text alone;
    - "number": the statement only works with it, as a number;
    - "both": it is returned and worked with.

    The layout is worked out from the statement unless it is passed in, as it
    is for a table that was loaded before the statement was known.
    """
    tokens = _significant(tokenize(statement))
    by_name = {name.lower(): name for name in columns}
    numeric = set(numeric)

    def column(token: Token) -> str | None:
        if token.kind == "position":
            position = int(token.text[1:])
            if not 1 <= position <= len(columns):
                raise DatapyError(
                    f"${position} is out of range: {table} has {len(columns)} column(s)"
                )
            return columns[position - 1]
        return by_name.get(_identifier(token) or "")

    def text_of(index: int) -> str:
        return tokens[index].text if 0 <= index < len(tokens) else ""

    replaced = {}  # token start -> new text
    for index, token in enumerate(tokens):
        blank_test = _blank_test(tokens, index)
        if blank_test:
            replaced[token.start] = blank_test
            replaced[tokens[index + 1].start] = ""  # the '' it was compared with
        elif token.kind == "file":
            replaced[token.start] = quote(table)
        elif token.kind == "position":
            replaced[token.start] = quote(column(token))
        elif token.kind == "number" and (
            _too_big(token.text) or needs_exact_decimal(token.text)
        ):
            # SQLite would round it before comparing; as text it is compared
            # digit for digit with a column of numbers this large.
            replaced[token.start] = f"'{token.text}'"

    select = _top_select(tokens, table)
    if select is None:
        # Not a plain select: compare and return numbers, as SQLite sees them.
        if layout is None:
            layout = {name: "number" for name in numeric}
        _expand_stars(tokens, replaced, columns, layout, set())
        return Rewritten(_apply(statement, replaced), layout)

    # What each item of the select list is: every column (*), one column on
    # its own, or something worked out.
    outputs = []  # for each output column, the numeric column it shows, if any
    alone = {}  # start of a token that is a column on its own -> column
    stars = set()  # starts of the * tokens that are whole items
    renamed = {}  # an alias given to a column on its own -> column
    unnamed = set()  # starts of the columns on their own that have no alias
    for item in select.items:
        prefix = 2 if len(item) > 2 and item[1].text == "." else 0
        body = item[prefix:]
        if len(body) == 1 and body[0].text == "*":
            stars.add(body[0].start)
            outputs.extend(name if name in numeric else None for name in columns)
            continue
        name = column(body[0]) if body and body[0].text != "*" else None
        has_alias = len(body) == 3 and body[1].word == "as" and _identifier(body[2])
        short_alias = (
            len(body) == 2
            and _identifier(body[1])
            and body[1].word not in ("isnull", "notnull")
        )
        if name is None or not (len(body) == 1 or has_alias or short_alias):
            outputs.append(None)
            continue
        outputs.append(name if name in numeric else None)
        if name in numeric:
            alone[body[0].start] = name
            if len(body) == 1:
                unnamed.add(body[0].start)
            else:
                renamed[_identifier(body[-1])] = name

    nested = _nested(tokens)
    uses = {}  # start of a token that needs the number -> column
    clause = ""
    for index, token in enumerate(tokens):
        if index >= select.after and index not in nested and token.depth == 0:
            if token.word in ("where", "group", "order", "having", "limit"):
                clause = token.word
        if token.start in alone or token.kind == "file":
            continue
        if text_of(index + 1) == "(" or token.word in _NOT_A_COLUMN:
            continue
        name = column(token) if token.kind in ("word", "name", "position") else None
        after_from = index >= select.after and index not in nested
        if after_from and text_of(index - 1) != "." and _identifier(token) in renamed:
            name = renamed[_identifier(token)]
        # "order by 2" sorts by the second output column.
        if (
            after_from
            and clause in ("order", "group")
            and token.depth == 0
            and token.kind == "number"
            and token.text.isdigit()
            and (tokens[index - 1].word == "by" or text_of(index - 1) == ",")
            and (
                index + 1 == len(tokens)
                or text_of(index + 1) == ","
                or tokens[index + 1].word in _AFTER_A_SORT_TERM
            )
            and 1 <= int(token.text) <= len(outputs)
        ):
            name = outputs[int(token.text) - 1]
        if name in numeric:
            uses[token.start] = (name, after_from and text_of(index - 1) != ".")

    if layout is None:
        returned = set(alone.values()) | (numeric if stars else set())
        used = {name for name, _ in uses.values()}
        layout = {
            name: (
                "text" if name not in used else "both" if name in returned else "number"
            )
            for name in numeric
        }

    def original(name: str) -> str:
        return quote(text_column(name, columns))

    for start, name in alone.items():
        if layout.get(name) == "both":
            alias = f" as {quote(name)}" if start in unnamed else ""
            replaced[start] = original(name) + alias
    for start, (name, qualify) in uses.items():
        # After the from clause a bare name could also mean the output column,
        # which now holds the text. Naming the table says which one is meant.
        if layout.get(name) == "both" and qualify:
            replaced[start] = f"{select.table}.{quote(name)}"
    _expand_stars(tokens, replaced, columns, layout, stars)
    return Rewritten(_apply(statement, replaced), layout)


def _expand_stars(tokens, replaced, columns, layout, originals) -> None:
    """Replace `*` with the columns of the file, leaving out the stored copies.

    The stars in `originals` show each value as it is in the file; any other
    shows numbers as numbers.
    """
    if "both" not in layout.values():
        return
    for index, token in enumerate(tokens):
        before = tokens[index - 1] if index else None
        after = tokens[index + 1] if index + 1 < len(tokens) else None
        if token.text != "*" or before is None:
            continue
        if not (before.word in ("select", "distinct", "all") or before.text in ",."):
            continue
        if after is not None and not (after.text == "," or after.word == "from"):
            continue
        prefix = ""
        if before.text == ".":
            prefix = tokens[index - 2].text + "."
            replaced[tokens[index - 2].start] = replaced[before.start] = ""
        names = []
        for name in columns:
            if token.start in originals and layout.get(name) == "both":
                copy = quote(text_column(name, columns))
                names.append(f"{prefix}{copy} as {quote(name)}")
            else:
                names.append(prefix + quote(name))
        replaced[token.start] = ", ".join(names)


def _apply(statement: str, replaced: dict[int, str]) -> str:
    """Rebuild a statement with some tokens replaced and its comments dropped."""
    parts = []
    for token in tokenize(statement):
        if token.kind == "comment":
            parts.append(" ")
        else:
            parts.append(replaced.get(token.start, token.text))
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
