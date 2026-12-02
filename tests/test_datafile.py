import pathlib

import pytest

import datapy
from datapy import DatapyError


@pytest.fixture
def path(tmp_path, monkeypatch):
    (tmp_path / "people.csv").write_text("name,age\nAnn,49\nBob,7\nCy,101\n")
    monkeypatch.chdir(tmp_path)
    return "people.csv"


def rows(result):
    return [tuple(row) for row in result]


def test_with_statement(path):
    with datapy.open(path) as people:
        assert people.columns == ["name", "age"]
        result = people.query("select name from people.csv where age > 40 order by age")
        assert rows(result) == [("Ann",), ("Cy",)]
    assert people.closed


def test_several_queries_read_the_file_once(path):
    with datapy.open(path) as people:
        pathlib.Path(path).unlink()
        assert len(people.query("select * from people.csv")) == 3
        row = people.query("select $1, $2 from people.csv where $1 = 'Bob'").rows[0]
        assert (row["name"], row["age"]) == ("Bob", "7")


def test_file_can_be_named_by_path_file_name_or_stem(tmp_path, path):
    full = tmp_path / "people.csv"
    with datapy.open(full) as people:
        for name in (f'"{full}"', "people.csv", "people", "./people.csv"):
            assert len(people.query(f"select * from {name}")) == 3


def test_naming_another_file_is_an_error(path):
    with datapy.open(path) as people:
        with pytest.raises(
            DatapyError, match="names other.csv, but the open file is people.csv"
        ):
            people.query("select * from other.csv")
        with pytest.raises(DatapyError, match="no file found"):
            people.query("select 1")


def test_options(tmp_path):
    path = tmp_path / "t.txt"
    path.write_text("Ann;49\nBob;7\n")
    with datapy.open(path, header=False, delimiter=";") as data:
        assert data.columns == ["$1", "$2"]
        assert rows(data.query("select $1 from t where $2 < 10")) == [("Bob",)]


def test_query_after_close(path):
    people = datapy.open(path)
    people.close()
    people.close()
    with pytest.raises(DatapyError, match="people.csv is closed"):
        people.query("select * from people")


def test_closed_when_the_block_raises(path):
    with pytest.raises(RuntimeError):
        with datapy.open(path) as people:
            raise RuntimeError
    assert people.closed


def test_still_read_only(path):
    with datapy.open(path) as people:
        with pytest.raises(DatapyError, match="only select statements"):
            people.query("delete from people")
        assert len(people.query("select * from people")) == 3


def test_missing_file():
    with pytest.raises(DatapyError, match="cannot read nope.csv"):
        datapy.open("nope.csv")
