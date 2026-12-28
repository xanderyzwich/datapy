"""Values come back exactly as they are in the file, but compare as numbers."""

import pytest

import datapy
from datapy import _datafile, _reader
from datapy._statement import rewrite

ITEMS = """item,price,qty,code
a,10.50,+5,007
b,3,12,10
c,1e3,7,3
d,,2,
e,10.5,30,44
"""


@pytest.fixture(params=["streamed or loaded", "opened"])
def run(request, tmp_path, monkeypatch):
    """Run a statement through `datapy.query` or through an open file."""
    (tmp_path / "items.csv").write_text(ITEMS)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(_datafile, "BATCH_ROWS", 2)

    def run(statement):
        if request.param == "opened":
            with datapy.open("items.csv") as items:
                result = items.query(statement)
        else:
            result = datapy.query(statement)
        return result.columns, [tuple(row) for row in result]

    return run


def test_every_value_is_returned_as_written(run):
    columns, rows = run("select * from items.csv")
    assert columns == ["item", "price", "qty", "code"]
    assert rows == [
        ("a", "10.50", "+5", "007"),
        ("b", "3", "12", "10"),
        ("c", "1e3", "7", "3"),
        ("d", None, "2", None),
        ("e", "10.5", "30", "44"),
    ]


F = "from items.csv"

FIRST_COLUMN = [
    # Filtering and sorting use the number; the output keeps the text.
    (f"select price {F} where price > 4", ["10.50", "1e3", "10.5"]),
    (f"select * {F} where qty < 6", ["a", "d"]),
    (f"select price {F} order by price, item", [None, "3", "10.50", "10.5", "1e3"]),
    (f"select qty {F} order by qty desc limit 2", ["30", "12"]),
    (f"select qty, item {F} order by 1 desc limit 2", ["30", "12"]),
    (f"select $3 {F} where $3 between 5 and 7 order by $3", ["+5", "7"]),
    (f'select "QTY" {F} where "Qty" in (5, 7) order by qTy', ["+5", "7"]),
    # An alias still means the number when it is compared or sorted.
    (f"select qty as n {F} where n > 10 order by n desc", ["30", "12"]),
    (f"select qty n {F} order by n limit 1", ["2"]),
    (f"select i.qty {F} i where i.qty > 10 order by i.qty", ["12", "30"]),
    (f"select qty {F} as i where qty > 10 order by i.qty", ["12", "30"]),
    (f"select i.* {F} i where qty = 5", ["a"]),
    (f"select distinct qty {F} where qty > 10 order by qty", ["12", "30"]),
    (f"select price {F} where price = 10.5 order by item", ["10.50", "10.5"]),
    (f"select price {F} where price is null", [None]),
    (f"select price {F} where price = ''", [None]),
    (f"select qty {F} where (qty > 10 and (qty < 20))", ["12"]),
    (f"select qty {F} where qty > (select avg(qty) {F})", ["12", "30"]),
    (
        f"select price, count(*) {F} group by price order by price",
        [None, "3", "10.50", "1e3"],
    ),
    # Anything worked out is a number.
    (f"select price * 2 {F} where item = 'a'", [21.0]),
    (f"select max(qty) {F}", [30]),
    (f"select qty + 0 {F} where item = 'a'", [5]),
    # Not a plain select: numbers are returned as numbers.
    (f"select qty {F} where qty > 20 union select qty {F} where qty < 3", [2, 30]),
    (f"select * from (select * {F}) where qty > 20", ["e"]),
    (f"select qty from (select * {F}) where qty = 5", [5]),
]


@pytest.mark.parametrize("statement, expected", FIRST_COLUMN)
def test_first_column_of(run, statement, expected):
    assert [row[0] for row in run(statement)[1]] == expected


def test_column_names_are_unchanged(run):
    statement = f"select QTY, qty * 2, qty as n, item, max(qty, 1) {F} limit 1"
    assert run(statement)[0] == ["qty", "qty * 2", "n", "item", "max(qty, 1)"]
    assert run(f"select * {F} where qty > 1 order by price")[0] == [
        "item",
        "price",
        "qty",
        "code",
    ]
    assert run(f"select * from (select * {F})")[0] == ["item", "price", "qty", "code"]


def test_text_columns_are_untouched(run):
    assert [row[0] for row in run(f"select code {F} order by code")[1]] == [
        None,
        "007",
        "10",
        "3",
        "44",
    ]


@pytest.mark.parametrize(
    "statement, layout",
    [
        ("select * from t.csv", {"n": "text", "m": "text"}),
        ("select n from t.csv where s = 'x'", {"n": "text", "m": "text"}),
        ("select s from t.csv where n > 1", {"n": "number", "m": "text"}),
        ("select n, m + 1 from t.csv", {"n": "text", "m": "number"}),
        ("select n from t.csv order by n", {"n": "both", "m": "text"}),
        ("select * from t.csv where $3 > 1", {"n": "text", "m": "both"}),
        ("select n as x from t.csv order by x", {"n": "both", "m": "text"}),
        ("select n, s from t.csv order by 1", {"n": "both", "m": "text"}),
        (
            "select n from t.csv union select m from t.csv",
            {"n": "number", "m": "number"},
        ),
    ],
)
def test_a_column_is_stored_as_a_number_only_when_the_statement_needs_it(
    statement, layout
):
    assert rewrite(statement, "t.csv", ["s", "n", "m"], ["n", "m"]).layout == layout


BIG = """id,name
12345678901234567890,a
12345678901234567891,b
5,c
,d
99999999999999999999999999,e
"""


@pytest.mark.parametrize(
    "clauses, expected",
    [
        ("", ["a", "b", "c", "d", "e"]),
        ("where id > 12345678901234567890", ["b", "e"]),
        ("where id = 12345678901234567891", ["b"]),
        ("where id < 12345678901234567891 order by id", ["c", "a"]),
        ("where id in (12345678901234567890, 5)", ["a", "c"]),
        ("where id between 6 and 12345678901234567890", ["a"]),
        ("where id is null", ["d"]),
        ("order by id desc limit 3", ["e", "b", "a"]),
        ("where id = (select max(id) from big.csv)", ["e"]),
    ],
)
def test_numbers_too_large_for_sqlite_compare_exactly(
    tmp_path, monkeypatch, clauses, expected
):
    (tmp_path / "big.csv").write_text(BIG)
    monkeypatch.chdir(tmp_path)
    statement = f"select name, id from big.csv {clauses}"
    result = datapy.query(statement)
    assert [row["name"] for row in result] == expected
    assert all(row["id"] is None or row["id"] in BIG for row in result)
    with datapy.open("big.csv") as opened:
        assert [row["name"] for row in opened.query(statement)] == expected


def test_a_column_named_like_the_stored_copy(tmp_path):
    path = tmp_path / "t.csv"
    path.write_text("n,n:text\n1.50,a\n2,b\n")
    assert rewrite(
        "select * from t where n < 2", "t", ["n", "n:text"], ["n"]
    ).layout == {"n": "both"}
    result = datapy.query(f"select * from {path} where n < 2")
    assert result.columns == ["n", "n:text"]
    assert [tuple(row) for row in result] == [("1.50", "a")]


def test_other_values_in_a_column_of_very_large_numbers(tmp_path, monkeypatch):
    # The type comes from the first rows; later values may be anything.
    monkeypatch.setattr(_reader, "SAMPLE_ROWS", 2)
    path = tmp_path / "t.csv"
    path.write_text("id\n12345678901234567890\n7\nn/a\n2.5\nabc\n1e30\n")
    # Values that are not numbers compare as empty, so sort first.
    in_order = ["n/a", "abc", "2.5", "7", "12345678901234567890", "1e30"]
    statement = f"select id from {path} order by id"
    assert [row[0] for row in datapy.query(statement)] == in_order
    with datapy.open(path) as opened:
        assert [row[0] for row in opened.query("select id from t order by id")] == (
            in_order
        )
    over_five = f"select id from {path} where id > 5 and id < 99999999999999999999"
    assert [row[0] for row in datapy.query(over_five)] == ["12345678901234567890", "7"]


PRECISE = """name,value
a,1.1234567890123456
b,1.1234567890123457
c,1.5
d,
"""


@pytest.mark.parametrize(
    "clauses, expected",
    [
        ("", ["a", "b", "c", "d"]),
        ("where value > 1.1234567890123456", ["b", "c"]),
        ("where value = 1.1234567890123457", ["b"]),
        ("where value = 1.1234567890123456", ["a"]),
        ("where value < 1.1234567890123457 order by value", ["a"]),
        ("where value in (1.1234567890123456, 1.5)", ["a", "c"]),
        ("where value between 1.1234567890123456 and 1.1234567890123457", ["a", "b"]),
        ("where value is null", ["d"]),
        ("order by value desc limit 3", ["c", "b", "a"]),
        ("order by value", ["d", "a", "b", "c"]),
    ],
)
def test_decimals_with_more_digits_than_a_float_compare_exactly(
    tmp_path, monkeypatch, clauses, expected
):
    (tmp_path / "precise.csv").write_text(PRECISE)
    monkeypatch.chdir(tmp_path)
    statement = f"select name, value from precise.csv {clauses}"
    result = datapy.query(statement)
    assert [row["name"] for row in result] == expected
    assert all(row["value"] is None or row["value"] in PRECISE for row in result)
    with datapy.open("precise.csv") as opened:
        assert [row["name"] for row in opened.query(statement)] == expected


def test_group_by_keeps_decimals_that_a_float_would_merge(tmp_path, monkeypatch):
    (tmp_path / "precise.csv").write_text(PRECISE)
    monkeypatch.chdir(tmp_path)
    result = datapy.query(
        "select value, count(*) from precise.csv group by value order by value"
    )
    assert [tuple(row) for row in result] == [
        (None, 1),
        ("1.1234567890123456", 1),
        ("1.1234567890123457", 1),
        ("1.5", 1),
    ]


@pytest.mark.parametrize(
    "values, expected",
    [
        (["1.5", "10.50", "1e3"], "REAL"),
        (["0.12345678901234567"], _reader.PRECISE),
        (["1.1234567890123456", "1.1234567890123457"], _reader.PRECISE),
        (["123456789012345.6"], _reader.PRECISE),
        (["1.00000000000000"], "REAL"),  # 15 significant digits
    ],
)
def test_column_type_only_marks_decimals_needing_exact_comparison(values, expected):
    assert _reader.column_type(values) == expected


def test_other_values_in_a_precise_column(tmp_path, monkeypatch):
    # The type comes from the first rows; later values may be anything.
    monkeypatch.setattr(_reader, "SAMPLE_ROWS", 2)
    path = tmp_path / "t.csv"
    path.write_text("value\n1.1234567890123456\n7\nn/a\n2.5\nabc\n")
    # Values that are not numbers compare as empty, so sort first.
    in_order = ["n/a", "abc", "1.1234567890123456", "2.5", "7"]
    statement = f"select value from {path} order by value"
    assert [row[0] for row in datapy.query(statement)] == in_order
    with datapy.open(path) as opened:
        assert [
            row[0] for row in opened.query("select value from t order by value")
        ] == (in_order)
    over = f"select value from {path} where value > 1.1234567890123456 and value < 10"
    assert [row[0] for row in datapy.query(over)] == ["7", "2.5"]


LATE = (
    "name,age\n"
    + "".join(f"p{i},{20 + i % 50}\n" for i in range(5))
    + ("late,N/A\nempty,\nodd,-\n")
)


@pytest.mark.parametrize("opened", [False, True], ids=["query", "open"])
def test_a_value_that_is_not_a_number_compares_as_empty(tmp_path, monkeypatch, opened):
    monkeypatch.setattr(_reader, "SAMPLE_ROWS", 3)
    monkeypatch.setattr(_datafile, "BATCH_ROWS", 2)
    path = tmp_path / "t.csv"
    path.write_text(LATE)

    def run(statement):
        if opened:
            with datapy.open(path) as data:
                assert data.unfit == {"age": 2}
                return data.query(statement.replace(str(path), "t"))
        return datapy.query(statement)

    over = run(f"select name, age from {path} where age > 22")
    assert [tuple(row) for row in over] == [("p3", "23"), ("p4", "24")]
    assert over.unfit == {"age": 2}  # "" is empty, not unfit
    # Still returned as written, and left out of calculations.
    everything = run(f"select name, age from {path} order by age desc")
    assert [row["age"] for row in everything][-3:] == ["N/A", None, "-"]
    assert tuple(run(f"select max(age), count(age) from {path}").rows[0]) == (24, 5)
    # Run on its own, a statement checks only the columns it compares; an
    # open file has checked every numeric column once, when it was read.
    assert run(f"select age from {path}").unfit == ({"age": 2} if opened else {})


def test_values_that_are_not_numbers_in_a_large_number_column(tmp_path, monkeypatch):
    monkeypatch.setattr(_reader, "SAMPLE_ROWS", 2)
    path = tmp_path / "t.csv"
    path.write_text("id\n12345678901234567890\n7\nN/A\n")
    result = datapy.query(f"select id from {path} where id > 5 order by id")
    assert [row[0] for row in result] == ["7", "12345678901234567890"]
    assert result.unfit == {"id": 1}


def test_bad_rows_are_counted_as_they_are_reached(tmp_path, monkeypatch):
    monkeypatch.setattr(_reader, "SAMPLE_ROWS", 2)
    monkeypatch.setattr(_datafile, "BATCH_ROWS", 2)
    path = tmp_path / "t.csv"
    path.write_text("a,b\n1,2\n3,4\n5\n6,7\n8,9,10\n11,12\n")
    with datapy.stream(f"select a from {path}", skip_bad_rows=True) as result:
        assert result.streamed and result.skipped == 0
        assert [row[0] for row in result] == ["1", "3", "6", "11"]
        assert result.skipped == 2
