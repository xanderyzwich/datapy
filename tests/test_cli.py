import io
import subprocess
import sys

import pytest

from datapy.cli import main


@pytest.fixture
def people(tmp_path, monkeypatch):
    (tmp_path / "people.csv").write_text("name,age\nAnn,49\nBob,7\nCy,101\n")
    monkeypatch.chdir(tmp_path)
    return "people.csv"


def test_select_all(people, capsys):
    assert main(["-sa", "people.csv"]) == 0
    assert capsys.readouterr().out == "name,age\nAnn,49\nBob,7\nCy,101\n"


def test_select_all_with_clauses(people, capsys):
    assert main(["-sa", "people.csv", "where age > 40 order by age desc"]) == 0
    assert capsys.readouterr().out == "name,age\nCy,101\nAnn,49\n"


def test_select_columns(people, capsys):
    assert main(["-s", "age, $1", "people.csv", "where name = 'Bob'"]) == 0
    assert capsys.readouterr().out == "age,name\n7,Bob\n"


def test_long_flags_and_any_order_of_short_flags(people, capsys):
    assert main(["--file", "--select", "--all", "people.csv", "limit 1"]) == 0
    assert main(["-afs", "people.csv", "limit 1"]) == 0
    assert capsys.readouterr().out == "name,age\nAnn,49\n" * 2


def test_statement_as_one_argument(people, capsys):
    assert main(["select name from people.csv where age > 40"]) == 0
    assert capsys.readouterr().out == "name\nAnn\nCy\n"


def test_clause_keywords_are_case_insensitive(people, capsys):
    assert main(["-sa", "people.csv", "ORDER  BY age LIMIT 1"]) == 0
    assert capsys.readouterr().out == "name,age\nBob,7\n"


def test_file_name_with_spaces(tmp_path, monkeypatch, capsys):
    (tmp_path / "my people.csv").write_text("name\nAnn\n")
    monkeypatch.chdir(tmp_path)
    assert main(["-sa", "my people.csv"]) == 0
    assert capsys.readouterr().out == "name\nAnn\n"


def test_options_may_follow_the_arguments(people, capsys):
    assert main(["-sa", "people.csv", "-d", ",", "limit 1"]) == 0
    assert capsys.readouterr().out == "name,age\nAnn,49\n"


def test_double_dash_ends_the_options(people, capsys):
    assert main(["-s", "--", "-age", "people.csv", "limit 1"]) == 0
    assert capsys.readouterr().out == "-age\n-49\n"


@pytest.mark.parametrize(
    "argv, message",
    [
        (["-a", "people.csv"], "needs -s/--select"),
        (["-sa", "people.csv", "where age > 40", "order by age"], "too many"),
        (["-sa", "people.csv", "where", "age", ">", "40"], "one set of quotes"),
        (["-sa", "from", "people.csv"], "CLAUSES must start with"),
        (["-sa", "people.csv", "where"], "CLAUSES must start with"),
        (["-s", "people.csv"], "missing FILE"),
        (["-s", " ", "people.csv"], "COLUMNS is empty"),
        (["-s", "name", "people.csv", "nonsense"], "CLAUSES must start with"),
        (["select", "name", "from", "people.csv"], "must be one argument"),
        (["--bogus", "select 1"], "unrecognized arguments"),
    ],
)
def test_usage_errors_exit_2(people, capsys, argv, message):
    with pytest.raises(SystemExit) as exit_info:
        main(argv)
    assert exit_info.value.code == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert message in captured.err


@pytest.mark.parametrize("flag", ["-h", "--help"])
def test_help(capsys, flag):
    with pytest.raises(SystemExit) as exit_info:
        main([flag])
    assert exit_info.value.code == 0
    out = capsys.readouterr().out
    for expected in (
        "usage: datapy -sa",
        "--select",
        "--all",
        "CLAUSES",
        "examples:",
        "exit status",
    ):
        assert expected in out


@pytest.mark.parametrize("flag", ["-V", "--version"])
def test_version(capsys, flag):
    with pytest.raises(SystemExit) as exit_info:
        main([flag])
    assert exit_info.value.code == 0
    assert capsys.readouterr().out.startswith("datapy ")


def test_standard_input(capsys, monkeypatch):
    monkeypatch.setattr("sys.stdin", io.StringIO("name,age\nAnn,49\nBob,7\n"))
    assert main(["-sa", "-", "where $2 > 40"]) == 0
    assert capsys.readouterr().out == "name,age\nAnn,49\n"


def test_empty_standard_input(capsys, monkeypatch):
    monkeypatch.setattr("sys.stdin", io.StringIO(""))
    assert main(["-sa", "-"]) == 1
    assert "standard input is empty" in capsys.readouterr().err


def test_no_header_and_tab_delimiter(tmp_path, monkeypatch, capsys):
    (tmp_path / "t.tsv").write_text("Ann\t49\nBob\t7\n")
    monkeypatch.chdir(tmp_path)
    assert main(["-H", "-d", "\\t", "-s", "$1", "t.tsv", "where $2 < 10"]) == 0
    assert capsys.readouterr().out == "Bob\n"


def test_error_goes_to_stderr(people, capsys):
    assert main(["-sa", "nope.csv"]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err.startswith("datapy: error: cannot read nope.csv")


def test_invalid_sql_exits_1(people, capsys):
    assert main(["-sa", "people.csv", "where nope = 1"]) == 1
    assert "no such column" in capsys.readouterr().err


def test_no_arguments_prints_help(capsys):
    assert main([]) == 2
    assert "usage: datapy" in capsys.readouterr().err


def test_python_dash_m(people):
    done = subprocess.run(
        [sys.executable, "-m", "datapy", "-sa", "people.csv", "limit 1"],
        capture_output=True,
        text=True,
    )
    assert done.returncode == 0
    assert done.stdout == "name,age\nAnn,49\n"
