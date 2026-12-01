import io
import subprocess
import sys

import pytest

from datapy.cli import main


@pytest.fixture
def people(tmp_path, monkeypatch):
    (tmp_path / "people.csv").write_text("name,age\nAnn,49\nBob,7\n")
    monkeypatch.chdir(tmp_path)
    return "people.csv"


def test_query_as_one_argument(people, capsys):
    assert main(["select name from people.csv where age > 40"]) == 0
    assert capsys.readouterr().out == "name\nAnn\n"


def test_query_as_separate_words(people, capsys):
    assert (
        main(["select", "$2", "from", "people.csv", "where", "$1", "=", "'Bob'"]) == 0
    )
    assert capsys.readouterr().out == "age\n7\n"


def test_select_all(people, capsys):
    assert main(["-sa", "from", "people.csv", "where", "name = 'Ann'"]) == 0
    assert capsys.readouterr().out == "name,age\nAnn,49\n"


def test_combined_short_flags_in_any_order(people, capsys):
    assert main(["-afs", "from", "people.csv", "limit", "1"]) == 0
    assert capsys.readouterr().out == "name,age\nAnn,49\n"


def test_select_flag(people, capsys):
    assert main(["--file", "--select", "name", "from", "people.csv"]) == 0
    assert capsys.readouterr().out == "name\nAnn\nBob\n"


def test_select_flag_with_a_full_statement(people, capsys):
    assert main(["-s", "select name from people.csv limit 1"]) == 0
    assert capsys.readouterr().out == "name\nAnn\n"


def test_double_dash_ends_the_options(people, capsys):
    assert main(["-s", "--", "-age", "from", "people.csv", "limit", "1"]) == 0
    assert capsys.readouterr().out == "-age\n-49\n"


@pytest.mark.parametrize(
    "argv, message",
    [
        (["-a", "from", "people.csv"], "needs -s/--select"),
        (["-sa", "select * from people.csv"], "start QUERY at 'from'"),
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
    for expected in ("usage: datapy", "--select", "--all", "examples:", "exit status"):
        assert expected in out


@pytest.mark.parametrize("flag", ["-V", "--version"])
def test_version(capsys, flag):
    with pytest.raises(SystemExit) as exit_info:
        main([flag])
    assert exit_info.value.code == 0
    assert capsys.readouterr().out.startswith("datapy ")


def test_standard_input(capsys, monkeypatch):
    monkeypatch.setattr("sys.stdin", io.StringIO("name,age\nAnn,49\nBob,7\n"))
    assert main(["-sa", "from", "-", "where", "age > 40"]) == 0
    assert capsys.readouterr().out == "name,age\nAnn,49\n"


def test_empty_standard_input(capsys, monkeypatch):
    monkeypatch.setattr("sys.stdin", io.StringIO(""))
    assert main(["-sa", "from", "-"]) == 1
    assert "standard input is empty" in capsys.readouterr().err


def test_no_header_and_tab_delimiter(tmp_path, monkeypatch, capsys):
    (tmp_path / "t.tsv").write_text("Ann\t49\nBob\t7\n")
    monkeypatch.chdir(tmp_path)
    assert main(["-H", "-d", "\\t", "select $1 from t.tsv where $2 < 10"]) == 0
    assert capsys.readouterr().out == "Bob\n"


def test_error_goes_to_stderr(people, capsys):
    assert main(["select * from nope.csv"]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err.startswith("datapy: error: cannot read nope.csv")


def test_no_query_prints_help(capsys):
    assert main([]) == 2
    assert "usage: datapy" in capsys.readouterr().err


def test_python_dash_m(people):
    done = subprocess.run(
        [sys.executable, "-m", "datapy", "-sa", "from", "people.csv"],
        capture_output=True,
        text=True,
    )
    assert done.returncode == 0
    assert done.stdout == "name,age\nAnn,49\nBob,7\n"
