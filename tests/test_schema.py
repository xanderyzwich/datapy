"""A schema describes a file once, so that it can be read the same way again."""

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
