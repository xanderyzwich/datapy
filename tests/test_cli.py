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


def test_combined_short_flags_from_issue_7(people, capsys):
    assert main(["-fsa", "from", "people.csv", "where", "name = 'Ann'"]) == 0
    assert capsys.readouterr().out == "name,age\nAnn,49\n"


def test_select_flag(people, capsys):
    assert main(["--file", "--select", "name", "from", "people.csv"]) == 0
    assert capsys.readouterr().out == "name\nAnn\nBob\n"


def test_all_flag_rejects_a_full_statement(people, capsys):
    assert main(["-a", "select * from people.csv"]) == 1
    assert "start the query at 'from'" in capsys.readouterr().err


def test_no_header_and_tab_delimiter(tmp_path, monkeypatch, capsys):
    (tmp_path / "t.tsv").write_text("Ann\t49\nBob\t7\n")
    monkeypatch.chdir(tmp_path)
    assert main(["--no-header", "-d", "\\t", "select $1 from t.tsv where $2 < 10"]) == 0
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
        [sys.executable, "-m", "datapy", "-a", "from", "people.csv"],
        capture_output=True,
        text=True,
    )
    assert done.returncode == 0
    assert done.stdout == "name,age\nAnn,49\nBob,7\n"
