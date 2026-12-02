"""The tokenizer that every decision about a statement is made from."""

import pytest

from datapy._statement import find_files, rewrite, split_row_wise, tokenize


def kinds(statement):
    return [(t.kind, t.text) for t in tokenize(statement) if t.kind != "space"]


@pytest.mark.parametrize(
    "statement",
    [
        "select * from people.csv where age > 40",
        "select \"a b\", [c], `d` from 'my file.csv' -- note\nwhere x = 'it''s'",
        "select $1 /* unfinished",
        "select 'unfinished from x",
    ],
)
def test_tokens_join_back_into_the_statement(statement):
    assert "".join(token.text for token in tokenize(statement)) == statement


def test_kinds():
    assert kinds('select $2, "a" from ./p.csv where n >= 1.5e3 -- x') == [
        ("word", "select"),
        ("position", "$2"),
        ("op", ","),
        ("name", '"a"'),
        ("word", "from"),
        ("file", "./p.csv"),
        ("word", "where"),
        ("word", "n"),
        ("op", ">="),
        ("number", "1.5e3"),
        ("comment", "-- x"),
    ]


def test_depth_counts_brackets():
    depths = {t.text: t.depth for t in tokenize("a ( b ( c ) d ) e")}
    assert depths == {" ": 0, "a": 0, "(": 1, "b": 1, "c": 2, ")": 0, "d": 1, "e": 0}


@pytest.mark.parametrize(
    "statement, files",
    [
        ("select * from a.csv", {"a.csv"}),
        ("select * from 'my file.csv' where x = 'from b.csv'", {"my file.csv"}),
        ("select * from - where a > 1", {"-"}),
        ("select * from\n  /* here */ a.csv", {"a.csv"}),
        ("select * from (select * from a.csv)", {"a.csv"}),
        ("select * from a.csv where x in (select y from b.csv)", {"a.csv", "b.csv"}),
        ("select * from a.csv where x is distinct from y", {"a.csv"}),
        ('select "from" from a.csv -- from b.csv', {"a.csv"}),
    ],
)
def test_find_files(statement, files):
    assert find_files(statement) == files


def test_rewrite_drops_comments_and_names_the_table():
    sql = rewrite("select $2 from a.csv -- $9 from b", "a.csv", ["x", "y"])
    assert sql.sql == 'select "y" from "a.csv"'


@pytest.mark.parametrize(
    "sql, expected",
    [
        ("select a from t where b > 1", ("select a from t where b > 1", None)),
        ("select a from t limit 5", ("select a from t", 5)),
        (
            "select a from t where b = 'limit 5'",
            ("select a from t where b = 'limit 5'", None),
        ),
        ("select a from t limit 2, 5", None),
        ("select a from t where b in (select c from t limit 5)", None),
        ("select a from t order by a", None),
        ('select "order" from t', ('select "order" from t', None)),
        ('select "rowid" from t', None),
    ],
)
def test_split_row_wise(sql, expected):
    assert split_row_wise(sql) == expected
