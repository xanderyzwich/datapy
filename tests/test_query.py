import pytest

import sqlite3

import datapy
from datapy import DatapyError, query

PEOPLE = """name, age, job, zip
Ann, 49, engineer, 01234
Bob, 7, student, 30301
Cy, 101, retired, 99501
"""


@pytest.fixture
def people(tmp_path):
    path = tmp_path / "people.csv"
    path.write_text(PEOPLE)
    return str(path)


def rows(result):
    return [tuple(row) for row in result]


def test_select_all(people):
    result = query(f"select * from {people}")
    assert result.columns == ["name", "age", "job", "zip"]
    assert len(result) == 3
    assert rows(result)[0] == ("Ann", "49", "engineer", "01234")


def test_select_columns_by_name(people):
    result = query(f"select name, job from {people} where name = 'Bob'")
    assert rows(result) == [("Bob", "student")]


def test_select_columns_by_position(people):
    result = query(f"select $2, $1 from {people} where $1 = 'Ann'")
    assert result.columns == ["age", "name"]
    assert rows(result) == [("49", "Ann")]


def test_numbers_compare_as_numbers(people):
    # As text, '7' > '49' and '101' < '49'.
    result = query(f"select name from {people} where age > 40 order by age")
    assert rows(result) == [("Ann",), ("Cy",)]


def test_leading_zeros_stay_text(people):
    assert rows(query(f"select zip from {people} where name = 'Ann'")) == [("01234",)]


def test_rows_are_addressable_by_name(people):
    row = query(f"select * from {people} limit 1").rows[0]
    assert row["name"] == row[0] == "Ann"


def test_keywords_are_case_insensitive(people):
    assert len(query(f"SELECT name FROM {people} WHERE age < 50;")) == 2


def test_no_header(people):
    result = query(f"select $1 from {people} where $2 = '7'", header=False)
    assert result.columns == ["$1"]
    assert rows(result) == [("Bob",)]


def test_delimiter_and_quoted_file_name(tmp_path):
    path = tmp_path / "my data.txt"
    path.write_text("a|b\n1|x\n2.5|y\n")
    result = query(f"select a from \"{path}\" where b = 'y'", delimiter="|")
    assert rows(result) == [("2.5",)]


def test_dollar_and_from_inside_strings_are_left_alone(tmp_path):
    path = tmp_path / "t.csv"
    path.write_text("note\ncosts $1 from me\n")
    result = query(f"select note from {path} where note = 'costs $1 from me'")
    assert len(result) == 1


def test_missing_and_empty_fields(tmp_path):
    path = tmp_path / "t.csv"
    path.write_text("a,b\n1,\n2,\n3,4\n")
    assert rows(query(f"select a from {path} where b is null order by a")) == [
        ("1",),
        ("2",),
    ]


def test_an_empty_field_is_null_in_every_column(tmp_path):
    path = tmp_path / "t.csv"
    path.write_text("name,job,age\nAnn,,\nBob,,\nCy,dev,30\n")

    def names(condition):
        return [row["name"] for row in query(f"select * from {path} where {condition}")]

    assert query(f"select job, age from {path}").rows[0][:] == (None, None)
    for column in ("job", "age", "$2", '"job"'):
        assert names(f"{column} is null") == ["Ann", "Bob"]
        # Null never equals anything, so = '' is read as "is null".
        assert names(f"{column} = ''") == ["Ann", "Bob"]
        assert names(f"{column} != ''") == ["Cy"]
        assert names(f"name <> '' and ({column} <> '')") == ["Cy"]
    # Only a column compared with '' is changed, not a value worked out from one.
    assert names("replace(name, 'Ann', '') = ''") == ["Ann"]
    assert names("name = 'Ann' or job = 'dev'") == ["Ann", "Cy"]
    assert len(query(f"select * from {path} t where t.job = ''")) == 2


@pytest.mark.parametrize(
    "statement, message",
    [
        ("", "no query"),
        ("select 1", "no file found"),
        ("select * from missing.csv", "cannot read missing.csv"),
        ("select * from {p} where $9 = 1", "out of range"),
        ("select nope from {p}", "no such column"),
        ("select * from {p}, other.csv", "only one file"),
        ("select * from {p} where age in (select age from other.csv)", "only one file"),
        ("delete from {p}", "only select statements"),
        ("select * from {p}; select * from {p}", "one statement"),
    ],
)
def test_errors(people, statement, message):
    with pytest.raises(DatapyError, match=message):
        query(statement.replace("{p}", people))


def test_query_cannot_write_files(people, tmp_path):
    target = tmp_path / "out.db"
    with datapy.open(people) as data:
        for statement in (f"vacuum into '{target}'", f"attach '{target}' as other"):
            with pytest.raises(DatapyError, match="only select statements"):
                data._table.execute(statement)
            with pytest.raises(DatapyError):
                query(f"{statement} -- from {people}")
    assert not target.exists()


@pytest.mark.skipif(
    sqlite3.sqlite_version_info < (3, 39, 0),
    reason="'is distinct from' arrived in SQLite 3.39",
)
def test_from_is_only_a_file_in_a_from_clause(tmp_path):
    path = tmp_path / "t.csv"
    path.write_text("a,b\n1,1\n2,\n")
    assert rows(query(f"select a from {path} where a is distinct from b")) == [("2",)]
    assert rows(query(f"select a from {path} where a is not distinct from b")) == [
        ("1",)
    ]


def test_comments_are_ignored(tmp_path):
    path = tmp_path / "t.csv"
    path.write_text("a\n1\n2\n")
    assert len(query(f"select a from {path} -- from elsewhere, $9")) == 2
    assert len(query(f"select a /* from x */ from {path} limit 1 /* one */")) == 1
    with pytest.raises(DatapyError, match="no file found"):
        query(f"select 1 -- from {path}")


@pytest.mark.parametrize(
    "data, delimiter",
    [
        ("name,note\ncafé,€5\n".encode("utf-8"), ","),
        ("name,note\ncafé,€5\n".encode("utf-8-sig"), ","),
        ("name,note\ncafé,€5\n".encode("cp1252"), ","),
        ("name\tnote\ncafé\t€5\n".encode("utf-16"), "\t"),
        (
            "name\tnote\r\ncafé\t€5\r\n".encode("utf-16-be").join([b"\xfe\xff", b""]),
            "\t",
        ),
    ],
    ids=[
        "utf-8",
        "utf-8 with a byte-order mark",
        "windows-1252",
        "utf-16",
        "utf-16-be",
    ],
)
def test_encodings(tmp_path, data, delimiter):
    path = tmp_path / "t.csv"
    path.write_bytes(data)
    result = query(
        f"select name, note from {path} where name = 'café'", delimiter=delimiter
    )
    assert result.columns == ["name", "note"]
    assert rows(result) == [("café", "€5")]


def test_bytes_that_are_not_utf_8_are_read_one_at_a_time(tmp_path):
    path = tmp_path / "t.csv"
    # UTF-8 and Windows-1252 in one file, and a byte that is in neither.
    path.write_bytes("a\ncafé ".encode() + b"caf\xe9 \x81\n")
    assert rows(query(f"select a from {path}")) == [("café café \x81",)]


def test_too_many_fields(tmp_path):
    path = tmp_path / "t.csv"
    path.write_text("a,b\n1,2,3\n")
    with pytest.raises(DatapyError, match="line 2 has 3 fields"):
        query(f"select * from {path}")


RAGGED = 'a,b\n1,2\n3\n4,5,6\n"7,7",8\n\n9,\n'


def test_too_few_fields(tmp_path):
    path = tmp_path / "t.csv"
    path.write_text(RAGGED)
    with pytest.raises(DatapyError, match="line 3 has 1 field, expected 2"):
        query(f"select * from {path}")
    with pytest.raises(DatapyError, match="line 3 has 1 field, expected 2"):
        datapy.open(path)


def test_skip_bad_rows(tmp_path):
    path = tmp_path / "t.csv"
    path.write_text(RAGGED)
    # A comma inside quotes is not a new field, and a blank line is not a row.
    kept = [("1", "2"), ("7,7", "8"), ("9", None)]
    assert rows(query(f"select * from {path}", skip_bad_rows=True)) == kept
    with datapy.stream(f"select * from {path}", skip_bad_rows=True) as result:
        assert result.skipped == 2  # both are within the rows read up front
        assert rows(result) == kept
    with datapy.stream(f"select count(*) from {path}", skip_bad_rows=True) as result:
        assert rows(result) == [(3,)]
        assert result.skipped == 2
    with datapy.open(path, skip_bad_rows=True) as data:
        assert data.skipped == 2
        assert len(data.query("select * from t")) == 3
    with datapy.open(tmp_path / "t.csv", skip_bad_rows=True, header=False) as data:
        assert data.skipped == 2 and len(data.query("select * from t")) == 4


def test_duplicate_header(tmp_path):
    path = tmp_path / "t.csv"
    path.write_text("a,A\n1,2\n")
    with pytest.raises(DatapyError, match="more than one column"):
        query(f"select * from {path}")
