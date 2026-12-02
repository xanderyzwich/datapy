"""Streaming: row-by-row statements never need the whole file in memory."""

import pytest

import datapy
from datapy import DatapyError, _datafile, _reader

PEOPLE = "name,age,job,zip\n" + "".join(
    f"{name},{age},{job},{zip_code}\n"
    for name, age, job, zip_code in [
        ("Ann", 49, "engineer", "01234"),
        ("Bob", 7, "student", "30301"),
        ("Cy", 101, "retired", "99501"),
        ("Di", "", "engineer", "30301"),
        ("Ed", 33, "student", ""),
        ("Flo", 49, "", "10001"),
        ("Gus", 68, "retired", "00501"),
    ]
)

ROW_BY_ROW = [
    "select * from people.csv",
    "select name, $2 from people.csv where age > 40",
    "select upper(name), age * 2 from people.csv where job like '%ent'",
    "select name from people.csv where age is null or zip = ''",
    "select name from people.csv where age between 30 and 70 limit 2",
    "select name from people.csv limit 0",
    "select name from people.csv where job = 'order by' or name = 'Di'",
    'select "name" from people.csv where coalesce(age, 0) < 10',
]

NEEDS_EVERY_ROW = [
    "select name from people.csv order by age desc, name",
    "select job, count(*) from people.csv group by job order by job",
    "select count(*), max(age), min(age) from people.csv",
    "select distinct job from people.csv order by job",
    "select name from people.csv where age > (select avg(age) from people.csv)",
    "select name from people.csv order by name limit 2 offset 1",
    "select max(age, 50) from people.csv order by 1",
    "select name from people.csv where age > 40 union select 'x' from people.csv",
]


@pytest.fixture
def people(tmp_path, monkeypatch):
    (tmp_path / "people.csv").write_text(PEOPLE)
    monkeypatch.chdir(tmp_path)
    # Small batches, so that every statement crosses several batch boundaries.
    monkeypatch.setattr(_datafile, "BATCH_ROWS", 2)


def rows(result):
    return [tuple(row) for row in result]


@pytest.mark.parametrize("statement", ROW_BY_ROW + NEEDS_EVERY_ROW)
def test_both_paths_give_the_same_rows(people, statement):
    with datapy.open("people.csv") as loaded:
        expected = loaded.query(statement)
    with datapy.stream(statement) as streamed:
        assert streamed.columns == expected.columns
        assert rows(streamed) == rows(expected)
    assert rows(datapy.query(statement)) == rows(expected)


@pytest.mark.parametrize("statement", ROW_BY_ROW)
def test_row_by_row_statements_are_streamed(people, statement):
    with datapy.stream(statement) as result:
        assert result.streamed


@pytest.mark.parametrize("statement", NEEDS_EVERY_ROW)
def test_other_statements_load_the_file(people, statement):
    with datapy.stream(statement) as result:
        assert not result.streamed


def test_reading_stops_when_enough_rows_are_found(tmp_path):
    path = tmp_path / "t.csv"
    lines = ["a,b"] + ["1,2"] * 5000 + ["this,line,is,broken"]
    path.write_text("\n".join(lines) + "\n")
    assert len(datapy.query(f"select * from {path} limit 3")) == 3
    with datapy.stream(f"select * from {path}") as result:
        assert next(result)["a"] == "1"
    with pytest.raises(DatapyError, match="line 5002 has 4 fields"):
        datapy.query(f"select * from {path}")
    with pytest.raises(DatapyError, match="line 5002 has 4 fields"):
        datapy.query(f"select count(*) from {path}")


def test_errors_in_the_statement_are_reported_before_reading(people):
    with pytest.raises(DatapyError, match="no such column: nope"):
        datapy.stream("select nope from people.csv")


def test_a_stream_is_closed_when_exhausted_or_left_early(people):
    result = datapy.stream("select * from people.csv")
    assert len(list(result)) == 7
    assert list(result) == []
    result.close()
    with datapy.stream("select * from people.csv") as result:
        next(result)
    assert list(result) == []


def test_line_ending_is_taken_from_the_first_line(tmp_path):
    for ending in ("\n", "\r\n", "\r"):
        path = tmp_path / "t.csv"
        path.write_bytes(f"a,b{ending}1,2{ending}".encode())
        with datapy.stream(f"select * from {path}") as result:
            assert result.line_ending == ending
            assert rows(result) == [("1", "2")]
        with datapy.open(path) as data:
            assert data.stream("select * from t").line_ending == ending


def test_datafile_stream(people):
    with datapy.open("people.csv") as loaded:
        result = loaded.stream("select name from people order by name limit 2")
        assert result.columns == ["name"]
        assert rows(result) == [("Ann",), ("Bob",)]


def test_types_come_from_the_first_rows(tmp_path, monkeypatch):
    monkeypatch.setattr(_reader, "SAMPLE_ROWS", 3)
    path = tmp_path / "t.csv"
    path.write_text("id,code\n1,10\n2,20\n3,30\nx,007\n5,\n")
    result = rows(datapy.query(f"select id, code from {path}"))
    # Whatever the sample decided, values come back as they are in the file.
    assert result == [("1", "10"), ("2", "20"), ("3", "30"), ("x", "007"), ("5", None)]
    # Both columns looked numeric in the sample, so they compare as numbers,
    # and the later "x" is not a number, so it compares as empty.
    assert rows(datapy.query(f"select code from {path} where code < 8")) == [("007",)]
    result = datapy.query(f"select id, code + 0 from {path} where id is null")
    assert rows(result) == [("x", 7)]
    assert result.unfit == {"id": 1}


def test_text_keeps_a_column_as_text(tmp_path, monkeypatch):
    monkeypatch.setattr(_reader, "SAMPLE_ROWS", 3)
    path = tmp_path / "t.csv"
    path.write_text("id,code\n1,10\n2,20\n3,30\n4,007\n")
    statement = f"select code from {path} where id = 4"
    assert rows(datapy.query(statement, text=["code"])) == [("007",)]
    assert rows(datapy.query(statement, text="$2")) == [("007",)]
    with datapy.open(path, text=["CODE"]) as data:
        assert rows(data.query("select code from t where id = 4")) == [("007",)]
    with pytest.raises(DatapyError, match="has no column 'nope'"):
        datapy.query(statement, text=["nope"])


@pytest.mark.parametrize("value", ["+5", "5.", " 7 ", ".5", "1e3", "-0", "12"])
def test_number_formats_are_read_the_same_on_both_paths(tmp_path, value):
    path = tmp_path / "t.csv"
    path.write_text(f"n\n{value}\n")
    streamed = rows(datapy.query(f"select n, typeof(n) from {path}"))
    with datapy.open(path) as data:
        loaded = rows(data.query("select n, typeof(n) from t"))
    assert streamed == loaded
    assert streamed[0][1] in ("integer", "real")
    assert streamed[0][0] == value.lstrip()  # the reader drops leading spaces
