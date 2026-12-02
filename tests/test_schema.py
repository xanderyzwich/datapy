"""A schema describes a file once, so that it can be read the same way again."""

import decimal
import io
import json

import pytest

import datapy
from datapy import DatapyError, Schema, schema_of

ORDERS = """id,customer,amount,big_id,zip
1,Ann,10.50,12345678901234567890,01234
2,Bob,3,5,30301
"""

SAVED = """{
  "delimiter": ",",
  "header": true,
  "columns": [
    {"name": "id", "type": "integer"},
    {"name": "customer", "type": "text"},
    {"name": "amount", "type": "decimal"},
    {"name": "big_id", "type": "integer"},
    {"name": "zip", "type": "text"}
  ]
}
"""


@pytest.fixture
def orders(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "orders.csv").write_text(ORDERS)
    return "orders.csv"


def test_schema_of_describes_the_columns(orders):
    schema = schema_of(orders)
    assert schema.columns == {
        "id": "integer",
        "customer": "text",
        "amount": "decimal",
        "big_id": "integer",
        "zip": "text",
    }
    assert (schema.delimiter, schema.header) == (",", True)
    assert schema.to_json() == SAVED
    assert schema_of(orders, text=["id"]).columns["id"] == "text"


def test_schema_of_a_file_without_a_header(tmp_path):
    path = tmp_path / "t.txt"
    path.write_text("Ann;49\nBob;7\n")
    schema = schema_of(path, header=False, delimiter=";")
    assert schema.to_dict() == {
        "delimiter": ";",
        "header": False,
        "columns": [
            {"name": "$1", "type": "text"},
            {"name": "$2", "type": "integer"},
        ],
    }


def test_save_and_load(orders):
    schema = schema_of(orders)
    schema.save("orders.json")
    assert open("orders.json", encoding="utf-8").read() == SAVED
    assert Schema.load("orders.json") == schema
    with pytest.raises(DatapyError, match="orders.json already exists"):
        schema.save("orders.json")
    Schema({"id": "text"}).save("orders.json", force=True)
    assert Schema.load("orders.json").columns == {"id": "text"}


def test_save_to_standard_output(orders, monkeypatch):
    output = io.StringIO()
    monkeypatch.setattr("sys.stdout", output)
    schema_of(orders).save("-")
    assert output.getvalue() == SAVED


def test_written_by_hand():
    schema = Schema([("name", "text"), ("age", "integer")], delimiter="\t")
    assert schema == Schema.from_dict(
        {
            "delimiter": "\t",
            "columns": [
                {"name": "name", "type": "text"},
                {"name": "age", "type": "integer"},
            ],
        }
    )
    assert schema != Schema({"name": "text", "age": "decimal"}, delimiter="\t")
    assert repr(schema) == (
        "Schema({'name': 'text', 'age': 'integer'}, delimiter='\\t', header=True)"
    )
    assert json.loads(schema.to_json()) == schema.to_dict()


@pytest.mark.parametrize(
    "data, message",
    [
        ([], "must be a JSON object"),
        ({}, 'needs a list of "columns"'),
        ({"columns": []}, "at least one column"),
        ({"columns": [{"name": "a"}]}, 'exactly a "name" and a "type"'),
        ({"columns": [{"name": "a", "type": "date"}]}, "type 'date'; the types are"),
        ({"columns": [{"name": "", "type": "text"}]}, "name must be text"),
        ({"columns": [{"name": 7, "type": "text"}]}, "name must be text"),
        (
            {"columns": [{"name": "a", "type": "text"}, {"name": "A", "type": "text"}]},
            "more than one column named 'A'",
        ),
        (
            {"columns": [{"name": "a", "type": "text"}], "colums": 1},
            "unknown key 'colums'",
        ),
        (
            {"columns": [{"name": "a", "type": "text"}], "delimiter": ";;"},
            "single character",
        ),
        (
            {"columns": [{"name": "a", "type": "text"}], "header": "yes"},
            "true or false",
        ),
    ],
)
def test_mistakes_in_a_schema(data, message):
    with pytest.raises(DatapyError, match=message):
        Schema.from_dict(data)


def test_mistakes_in_a_saved_schema(tmp_path):
    with pytest.raises(DatapyError, match="cannot read schema"):
        Schema.load(tmp_path / "missing.json")
    (tmp_path / "bad.json").write_text("{columns: []}")
    with pytest.raises(DatapyError, match="bad.json is not valid JSON"):
        Schema.load(tmp_path / "bad.json")
    (tmp_path / "typo.json").write_text('{"columns": [{"name": "a", "type": "int"}]}')
    with pytest.raises(DatapyError, match="typo.json: column 'a' has type 'int'"):
        Schema.load(tmp_path / "typo.json")
    with pytest.raises(DatapyError, match="a column must be a name and a type"):
        Schema(["abc"])
    with pytest.raises(DatapyError, match="cannot write"):
        Schema({"a": "text"}).save(tmp_path / "missing" / "dir.json")


def rows(result):
    return [tuple(row) for row in result]


READ_AS = {"id": "integer", "customer": "text", "amount": "decimal", "zip": "integer"}


@pytest.mark.parametrize("given_as", ["schema", "dict", "file"])
@pytest.mark.parametrize("opened", [False, True], ids=["query", "open"])
def test_a_schema_decides_the_types(orders, given_as, opened):
    schema = Schema({**READ_AS, "big_id": "text"})
    given = {
        "schema": schema,
        "dict": schema.to_dict(),
        "file": "orders.json",
    }[given_as]
    schema.save("orders.json", force=True)
    # zip is declared a number, so 01234 compares as 1234; big_id is text,
    # so it compares character by character.
    statement = "select id, zip from orders.csv where zip < 5000 and big_id < '2'"
    if opened:
        with datapy.open(orders, schema=given) as data:
            result = data.query(statement)
    else:
        result = datapy.query(statement, schema=given)
    assert rows(result) == [(1, 1234)]  # a schema returns typed values


def test_a_declared_number_is_not_guessed_from_the_first_rows(tmp_path):
    path = tmp_path / "t.csv"
    path.write_text("n\nN/A\n12\n3\n")
    plain = datapy.query(f"select n from {path} where n > 4")
    # Guessed as text, so compared character by character: "12" < "4".
    assert rows(plain) == [("N/A",)]
    declared = datapy.query(
        f"select n from {path} where n > 4",
        schema={"columns": [{"name": "n", "type": "integer"}]},
    )
    assert rows(declared) == [(12,)]
    assert declared.unfit == {"n": 1}


def test_a_declared_integer_too_large_for_sqlite_is_still_exact(tmp_path):
    path = tmp_path / "t.csv"
    path.write_text("id\n12345678901234567891\n12345678901234567890\n")
    result = datapy.query(
        f"select id from {path} order by id",
        schema={"columns": [{"name": "id", "type": "integer"}]},
    )
    assert rows(result) == [(12345678901234567890,), (12345678901234567891,)]


def test_columns_are_matched_by_name_in_any_order(tmp_path):
    path = tmp_path / "t.csv"
    path.write_text("B,a\nx,2\n")
    schema = Schema({"a": "integer", "b": "text"})
    result = datapy.query(f"select * from {path} where a > 1", schema=schema)
    assert result.columns == ["B", "a"]
    assert rows(result) == [("x", 2)]


def test_a_file_that_does_not_match_the_schema(tmp_path):
    path = tmp_path / "t.csv"
    path.write_text("a,c\n1,2\n")
    with pytest.raises(
        DatapyError,
        match="does not match the schema: it has no column 'b'; "
        "column 'c' is not in the schema",
    ):
        datapy.query(f"select * from {path}", schema=Schema({"a": "text", "b": "text"}))


def test_a_schema_names_the_columns_of_a_file_without_a_header(tmp_path):
    path = tmp_path / "t.txt"
    path.write_text("Ann;49\nBob;7\n")
    schema = Schema({"name": "text", "age": "integer"}, delimiter=";", header=False)
    result = datapy.query(f"select name, $2 from {path} where age < 10", schema=schema)
    assert result.columns == ["name", "age"]
    assert rows(result) == [("Bob", 7)]
    with pytest.raises(
        DatapyError, match="has 2 fields to a line, but the schema has 1"
    ):
        datapy.query(
            f"select * from {path}",
            schema=Schema({"a": "text"}, delimiter=";", header=False),
        )


def test_options_given_directly_win_over_the_schema(tmp_path):
    path = tmp_path / "t.csv"
    path.write_text("a,b\n1,2\n")
    schema = Schema({"a": "integer", "b": "integer"}, delimiter=";")
    assert rows(
        datapy.query(f"select a from {path}", schema=schema, delimiter=",")
    ) == [(1,)]
    with pytest.raises(DatapyError, match="does not match the schema"):
        datapy.query(f"select a from {path}", schema=schema)  # read with ";"
    texts = datapy.query(
        f"select a from {path} where a = '1'", schema=schema, delimiter=",", text=["a"]
    )
    assert rows(texts) == [("1",)]


def test_a_schema_of_the_wrong_kind(orders):
    with pytest.raises(
        DatapyError, match="schema must be a Schema, a dict or a file name"
    ):
        datapy.query("select * from orders.csv", schema=42)
    with pytest.raises(DatapyError, match="cannot read schema nope.json"):
        datapy.open(orders, schema="nope.json")


PRICES = """item,price,qty,id
a,10.50,+5,12345678901234567890
b,1e3,12,7
c,N/A,,8
"""
TYPES = {"item": "text", "price": "decimal", "qty": "integer", "id": "integer"}
D = decimal.Decimal


@pytest.mark.parametrize("opened", [False, True], ids=["query", "open"])
@pytest.mark.parametrize(
    "statement, expected",
    [
        (
            "select * from prices.csv",
            [
                ("a", D("10.50"), 5, 12345678901234567890),
                ("b", D("1E+3"), 12, 7),
                ("c", None, None, 8),
            ],
        ),
        (
            "select price as p from prices.csv where price > 5 order by p",
            [(D("10.50"),), (D("1E+3"),)],
        ),
        ("select qty, item from prices.csv order by 1 desc limit 1", [(12, "b")]),
        # Worked out by SQLite, so not converted.
        ("select qty + 1, sum(price) from prices.csv where item = 'a'", [(6, 10.5)]),
        ("select count(price) from prices.csv", [(2,)]),
        # Not one plain select: SQLite's own numbers.
        (
            "select qty from prices.csv where qty > 10 union select 1 from prices.csv",
            [(1,), (12,)],
        ),
    ],
)
def test_typed_values(tmp_path, monkeypatch, opened, statement, expected):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "prices.csv").write_text(PRICES)
    if opened:
        with datapy.open("prices.csv", schema=TYPES_SCHEMA) as data:
            result = data.query(statement)
    else:
        result = datapy.query(statement, schema=TYPES_SCHEMA)
    assert rows(result) == expected
    assert [type(value) for value in rows(result)[0]] == [
        type(value) for value in expected[0]
    ]


TYPES_SCHEMA = Schema(TYPES)


def test_typed_can_be_turned_off_or_used_without_a_schema(tmp_path):
    path = tmp_path / "t.csv"
    path.write_text("n,x\n10.50,1\n")
    statement = f"select n, x from {path}"
    assert rows(datapy.query(statement)) == [("10.50", "1")]
    assert rows(datapy.query(statement, typed=True)) == [(D("10.50"), 1)]
    schema = Schema({"n": "decimal", "x": "text"})
    assert rows(datapy.query(statement, schema=schema)) == [(D("10.50"), "1")]
    assert rows(datapy.query(statement, schema=schema, typed=False)) == [("10.50", "1")]
    with datapy.stream(statement, schema=schema) as streamed:
        assert streamed.streamed
        assert rows(streamed) == [(D("10.50"), "1")]


def test_a_value_that_is_not_a_number_comes_back_as_none(tmp_path):
    path = tmp_path / "t.csv"
    path.write_text("n\n1\n-\n2.5\n")
    result = datapy.query(f"select n from {path}", schema=Schema({"n": "integer"}))
    assert rows(result) == [(1,), (None,), (None,)]
    assert result.unfit == {"n": 1}  # 2.5 is a number, if not a whole one
