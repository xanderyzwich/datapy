import csv
import errno
import io
import os
import pathlib
import subprocess
import sys
import threading

import pytest

import datapy
import datapy.cli
from datapy.cli import main


@pytest.fixture
def people(tmp_path, monkeypatch):
    (tmp_path / "people.csv").write_text("name,age\nAnn,49\nBob,7\nCy,101\n")
    monkeypatch.chdir(tmp_path)
    return "people.csv"


def test_select_all(people, capsys):
    assert main(["-sa", "people.csv"]) == 0
    assert capsys.readouterr().out == "name,age\nAnn,49\nBob,7\nCy,101\n"


def test_where_and_order(people, capsys):
    assert main(["-sa", "people.csv", "-w", "age > 40", "-o", "age desc"]) == 0
    assert capsys.readouterr().out == "name,age\nCy,101\nAnn,49\n"


def test_clause_flags_work_in_any_order(people, capsys):
    assert main(["-l", "1", "-o", "age", "-sa", "people.csv", "-w", "age > 8"]) == 0
    assert capsys.readouterr().out == "name,age\nAnn,49\n"


def test_group(people, capsys):
    assert main(["-s", "age > 40, count(*)", "people.csv", "-g", "age > 40"]) == 0
    assert capsys.readouterr().out == "age > 40,count(*)\n0,1\n1,2\n"


def test_long_clause_flags(people, capsys):
    argv = ["--select", "name", "people.csv", "--where", "age < 100"]
    assert main(argv + ["--order", "name desc", "--limit", "1"]) == 0
    assert capsys.readouterr().out == "name\nBob\n"


def test_repeated_where_requires_every_condition(people, capsys):
    assert (
        main(["-sa", "people.csv", "-w", "age > 8 or age < 0", "-w", "age < 100"]) == 0
    )
    assert capsys.readouterr().out == "name,age\nAnn,49\n"


def test_repeated_order(people, capsys):
    assert main(["-s", "name", "people.csv", "-o", "age > 40", "-o", "name desc"]) == 0
    assert capsys.readouterr().out == "name\nBob\nCy\nAnn\n"


def test_clause_keyword_inside_the_value_is_tolerated(people, capsys):
    assert (
        main(["-sa", "people.csv", "-w", "where age > 100", "-o", "ORDER BY age"]) == 0
    )
    assert capsys.readouterr().out == "name,age\nCy,101\n"


def test_a_cluster_can_end_with_a_clause_flag(people, capsys):
    assert main(["-saw", "age > 100", "people.csv"]) == 0
    assert capsys.readouterr().out == "name,age\nCy,101\n"


def test_query_flag_takes_the_clauses_as_one_string(people, capsys):
    assert main(["-sa", "people.csv", "-q", "where age > 40 ORDER  BY age desc"]) == 0
    assert capsys.readouterr().out == "name,age\nCy,101\nAnn,49\n"


def test_select_columns(people, capsys):
    assert main(["-s", "age, $1", "people.csv", "-w", "name = 'Bob'"]) == 0
    assert capsys.readouterr().out == "age,name\n7,Bob\n"


def test_long_flags_and_any_order_of_short_flags(people, capsys):
    assert main(["--file", "--select", "--all", "people.csv", "-l", "1"]) == 0
    assert main(["-afs", "people.csv", "-l", "1"]) == 0
    assert capsys.readouterr().out == "name,age\nAnn,49\n" * 2


def test_statement_as_one_argument(people, capsys):
    assert main(["select name from people.csv where age > 40"]) == 0
    assert capsys.readouterr().out == "name\nAnn\nCy\n"


def test_file_name_with_spaces(tmp_path, monkeypatch, capsys):
    (tmp_path / "my people.csv").write_text("name\nAnn\n")
    monkeypatch.chdir(tmp_path)
    assert main(["-sa", "my people.csv"]) == 0
    assert capsys.readouterr().out == "name\nAnn\n"


def test_options_may_follow_the_arguments(people, capsys):
    assert main(["-sa", "people.csv", "-d", ",", "-l", "1"]) == 0
    assert capsys.readouterr().out == "name,age\nAnn,49\n"


def test_double_dash_ends_the_options(people, capsys):
    assert main(["-s", "-l", "1", "--", "-age", "people.csv"]) == 0
    assert capsys.readouterr().out == "-age\n-49\n"


@pytest.mark.parametrize(
    "argv, message",
    [
        (["-a", "people.csv"], "needs -s/--select"),
        (["-sa", "people.csv", "where age > 40"], "unexpected argument"),
        (["-sa", "from", "people.csv"], "unexpected argument"),
        (["-sa", "people.csv", "-q", "where a > 1", "-l", "1"], "one or the other"),
        (["-sa", "people.csv", "-q", "age > 40"], "must start with where"),
        (["-sa", "people.csv", "-w"], "expected one argument"),
        (["-sa", "people.csv", "-w", "where "], "-w needs a value"),
        (["-sa", "people.csv", "-l", "ten"], "invalid int value"),
        (["-sa", "people.csv", "-l", "-1"], "cannot be negative"),
        (["-w", "age > 40", "select * from people.csv"], "need -s/--select"),
        (["-s", "people.csv"], "missing FILE"),
        (["-s", " ", "people.csv"], "COLUMNS is empty"),
        (["select", "name", "from", "people.csv"], "must be one argument"),
        (["--bogus", "select 1"], "unrecognized arguments"),
    ],
)
def test_usage_errors_exit_2(people, capsys, monkeypatch, argv, message):
    monkeypatch.setattr("sys.stdin", io.StringIO(""))
    monkeypatch.setattr("sys.stdin.isatty", lambda: True, raising=False)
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
        "--where",
        "--order",
        "--query",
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
    assert main(["-sa", "-", "-w", "$2 > 40"]) == 0
    assert capsys.readouterr().out == "name,age\nAnn,49\n"


def test_file_can_be_left_out_when_input_is_piped(capsys, monkeypatch):
    monkeypatch.setattr("sys.stdin", io.StringIO("name,age\nAnn,49\nBob,7\n"))
    assert main(["-sa", "-w", "age > 40"]) == 0
    monkeypatch.setattr("sys.stdin", io.StringIO("name,age\nAnn,49\nBob,7\n"))
    assert main(["-s", "name", "-o", "name desc"]) == 0
    assert capsys.readouterr().out == "name,age\nAnn,49\nname\nBob\nAnn\n"


def test_text_flag_keeps_a_column_as_text(tmp_path, monkeypatch, capsys):
    (tmp_path / "t.csv").write_text("id,n\n7,1\n10,2\n")
    monkeypatch.chdir(tmp_path)
    assert main(["-s", "id", "t.csv", "-o", "id"]) == 0
    assert main(["-s", "id", "t.csv", "-o", "id", "-t", "id, $2"]) == 0
    assert capsys.readouterr().out == "id\n7\n10\nid\n10\n7\n"


def test_rows_before_an_error_are_still_written(tmp_path, monkeypatch, capsys):
    lines = ["a,b"] + ["1,2"] * 1500 + ["1,2,3"]
    (tmp_path / "t.csv").write_text("\n".join(lines) + "\n")
    monkeypatch.chdir(tmp_path)
    assert main(["-sa", "t.csv"]) == 1
    captured = capsys.readouterr()
    assert captured.out.count("\n") == 1501
    assert "line 1502 has 3 fields" in captured.err


def test_empty_standard_input(capsys, monkeypatch):
    monkeypatch.setattr("sys.stdin", io.StringIO(""))
    assert main(["-sa", "-"]) == 1
    assert "standard input is empty" in capsys.readouterr().err


def test_no_header_and_tab_delimiter(tmp_path, monkeypatch, capsys):
    (tmp_path / "t.tsv").write_text("Ann\t49\nBob\t7\n")
    monkeypatch.chdir(tmp_path)
    assert main(["-H", "-d", "\\t", "-s", "$1", "t.tsv", "-w", "$2 < 10"]) == 0
    assert capsys.readouterr().out == "Bob\n"


def test_error_goes_to_stderr(people, capsys):
    assert main(["-sa", "nope.csv"]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err.startswith("datapy: error: cannot read nope.csv")


def test_invalid_sql_exits_1(people, capsys):
    assert main(["-sa", "people.csv", "-w", "nope = 1"]) == 1
    assert "no such column" in capsys.readouterr().err


def test_no_arguments_prints_help(capsys):
    assert main([]) == 2
    assert "usage: datapy" in capsys.readouterr().err


def test_python_dash_m(people):
    done = subprocess.run(
        [sys.executable, "-m", "datapy", "-sa", "people.csv", "-l", "1"],
        capture_output=True,
        text=True,
    )
    assert done.returncode == 0
    assert done.stdout == "name,age\nAnn,49\n"


def test_bad_rows_stop_the_query_unless_skipped(tmp_path, capsys):
    path = tmp_path / "t.csv"
    path.write_text("a,b\n1,2\n3\n4,5,6\n7,8\n")
    assert main(["-sa", str(path)]) == 1
    assert "line 3 has 1 field, expected 2" in capsys.readouterr().err
    for flag in ("-k", "--skip-bad-rows"):
        assert main(["-sa", str(path), flag]) == 0
        captured = capsys.readouterr()
        assert captured.out == "a,b\n1,2\n7,8\n"
        assert captured.err == (
            "datapy: skipped 2 rows with the wrong number of fields\n"
        )
    assert main(["-sak", str(path), "-w", "a = 1"]) == 0
    assert capsys.readouterr().out == "a,b\n1,2\n"
    path.write_text("a,b\n1,2\n7,8\n")
    assert main(["-sak", str(path)]) == 0
    assert capsys.readouterr().err == ""


def test_forgotten_columns_are_not_taken_for_piped_input(people, monkeypatch, capsys):
    # As in a script or a scheduled job: standard input is not a terminal.
    monkeypatch.setattr("sys.stdin", io.StringIO("name,age\nAnn,49\n"))
    with pytest.raises(SystemExit) as stopped:
        main(["-s", people])
    assert stopped.value.code == 2
    error = capsys.readouterr().err
    assert "missing COLUMNS" in error and "is a file" in error
    # A column list that is not a file name still reads the piped input.
    assert main(["-s", "name"]) == 0
    assert capsys.readouterr().out == "name\nAnn\n"


@pytest.mark.parametrize("legacy", [None, True], ids=["this Python", "as before 3.11"])
@pytest.mark.parametrize("ending", ["\n", "\r\n", "\r"])
def test_fields_holding_a_line_break_are_quoted_whatever_the_ending(ending, legacy):
    """Python 3.10 quoted only the characters of the line terminator."""
    out = io.StringIO()
    rows = [["a", "b"], ["1", "two\nlines"], ["2", "bare\rreturn"], ["3", "x,y"]]
    options = {} if legacy is None else {"legacy": legacy}
    writer = datapy.cli._csv_writer(out, ",", ending, **options)
    writer.writerows(rows)
    assert out.getvalue() == ending.join(
        ["a,b", '1,"two\nlines"', '2,"bare\rreturn"', '3,"x,y"', ""]
    )
    # And it reads back as the same rows.
    assert list(csv.reader(io.StringIO(out.getvalue(), newline=""))) == rows


def test_values_that_are_not_numbers_are_reported(tmp_path, capsys):
    path = tmp_path / "t.csv"
    path.write_text("n,m\n1,1\n2,2\n" + "N/A,x\n" * 2)
    with pytest.MonkeyPatch.context() as patched:
        patched.setattr("datapy._reader.SAMPLE_ROWS", 2)
        assert main(["-sa", str(path), "-w", "n > 1 or m > 1"]) == 0
        captured = capsys.readouterr()
        assert captured.out == "n,m\n2,2\n"
        assert captured.err == (
            "datapy: 2 values are not numbers in column 'n', so treated as empty\n"
            "datapy: 2 values are not numbers in column 'm', so treated as empty\n"
        )
        assert main(["-sa", str(path)]) == 0  # nothing compared, nothing checked
        assert capsys.readouterr().err == ""


def test_schema_of_writes_a_schema_file(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "orders.csv").write_text("id;amount;zip\n1;10.50;01234\n")
    expected = datapy.schema_of("orders.csv", delimiter=";").to_json()
    assert main(["--schema-of", "orders.csv", "orders.json", "-d", ";"]) == 0
    assert (tmp_path / "orders.json").read_text() == expected
    assert capsys.readouterr() == ("", "")
    # Printed with -, as for testing or comparing with a saved one.
    assert main(["--schema-of", "orders.csv", "-", "-d", ";", "-t", "id"]) == 0
    assert '{"name": "id", "type": "text"}' in capsys.readouterr().out


def test_schema_of_keeps_an_existing_file(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "t.csv").write_text("a\n1\n")
    (tmp_path / "t.json").write_text("edited by hand")
    assert main(["--schema-of", "t.csv", "t.json"]) == 1
    assert "t.json already exists" in capsys.readouterr().err
    assert (tmp_path / "t.json").read_text() == "edited by hand"
    assert main(["--schema-of", "t.csv", "t.json", "--force"]) == 0
    assert '"integer"' in (tmp_path / "t.json").read_text()
    assert main(["--schema-of", "missing.csv", "x.json"]) == 1
    assert "cannot read missing.csv" in capsys.readouterr().err


@pytest.mark.parametrize(
    "arguments, message",
    [
        (["--schema-of", "t.csv"], "expected --schema-of FILE SCHEMA"),
        (["--schema-of", "t.csv", "a", "b"], "expected --schema-of FILE SCHEMA"),
        (["--schema-of", "-sa", "t.csv", "x"], "expected --schema-of FILE SCHEMA"),
        (["--schema-of", "t.csv", "x", "-w", "a > 1"], "do not apply to --schema-of"),
        (["--schema-of", "t.csv", "t.csv", "--force"], "t.csv is the data file"),
        (["-sa", "t.csv", "--force"], "--force only applies to --schema-of"),
    ],
)
def test_schema_of_usage_errors(tmp_path, monkeypatch, capsys, arguments, message):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "t.csv").write_text("a\n1\n")
    with pytest.raises(SystemExit) as stopped:
        main(arguments)
    assert stopped.value.code == 2
    assert message in capsys.readouterr().err
    assert (tmp_path / "t.csv").read_text() == "a\n1\n"


def test_query_with_a_schema(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "orders.csv").write_text("id;amount\n1;N/A\n2;10.50\n3;7\n")
    datapy.Schema({"id": "integer", "amount": "decimal"}, delimiter=";").save(
        "orders.json"
    )
    # Guessed from the rows, amount would be text: "N/A" > "8" > "10.50".
    assert main(["-sa", "orders.csv", "--schema", "orders.json", "-o", "amount"]) == 0
    captured = capsys.readouterr()
    assert captured.out == "id;amount\n1;N/A\n3;7\n2;10.50\n"
    assert captured.err == (
        "datapy: 1 value is not a number in column 'amount', so treated as empty\n"
    )
    # -d given here wins over the schema's, for output too.
    (tmp_path / "comma.csv").write_text("id,amount\n4,1.0\n")
    assert main(["-sa", "comma.csv", "--schema", "orders.json", "-d", ","]) == 0
    assert capsys.readouterr().out == "id,amount\n4,1.0\n"


def test_a_schema_for_a_file_without_a_header(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "t.csv").write_text("Ann,49\nBob,7\n")
    datapy.Schema({"name": "text", "age": "integer"}, header=False).save("t.json")
    assert main(["-s", "name", "t.csv", "--schema", "t.json", "-w", "age < 10"]) == 0
    assert capsys.readouterr().out == "Bob\n"  # no header in, none out


def test_schema_problems_on_the_command_line(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "t.csv").write_text("a\n1\n")
    assert main(["-sa", "t.csv", "--schema", "missing.json"]) == 1
    assert "cannot read schema missing.json" in capsys.readouterr().err
    datapy.Schema({"b": "text"}).save("t.json")
    assert main(["-sa", "t.csv", "--schema", "t.json"]) == 1
    assert "does not match the schema" in capsys.readouterr().err
    with pytest.raises(SystemExit) as stopped:
        main(["--schema-of", "t.csv", "x.json", "--schema", "t.json"])
    assert stopped.value.code == 2
    assert "--schema does not apply to --schema-of" in capsys.readouterr().err


def piped(data: bytes, *arguments, **environment):
    """Run the real command with bytes on standard input."""
    try:
        done = subprocess.run(
            [sys.executable, "-m", "datapy", *arguments],
            input=data,
            capture_output=True,
            cwd=pathlib.Path(__file__).resolve().parent.parent,
            env={**os.environ, **environment},
            timeout=60,
        )
    except subprocess.TimeoutExpired as hung:
        # Fail with what the command did say, instead of waiting for it.
        pytest.fail(
            f"datapy {arguments} was still running after {hung.timeout} s;"
            f" input={data!r}, stdout={hung.stdout!r}, stderr={hung.stderr!r}"
        )
    assert done.stderr == b"", done.stderr.decode()
    return done.stdout


@pytest.mark.skipif(os.name == "nt", reason="Windows has no LC_ALL locales")
@pytest.mark.parametrize("locale", ["C.UTF-8", "C", "POSIX"])
def test_piped_bytes_are_read_like_a_file(locale):
    expected = "name\ncafé €5\n".encode("utf-8")
    environment = {"LC_ALL": locale, "PYTHONUTF8": "0", "PYTHONIOENCODING": ""}
    for encoding in ("utf-8", "utf-8-sig", "cp1252"):
        data = "name,n\ncafé €5,1\nx,0\n".encode(encoding)
        assert piped(data, "-s", "name", "-w", "n = 1", **environment) == expected
    data = "name\tn\ncafé €5\t1\n".encode("utf-16")
    assert piped(data, "-s", "name", "-d", "\\t", **environment) == expected


def test_line_breaks_inside_a_piped_field_are_kept():
    data = b'a,b\n"one\r\ntwo",1\n'
    assert piped(data, "-sa") == data


@pytest.mark.parametrize("line_ending", ["\n", "\r\n", "\r"])
@pytest.mark.parametrize("encoding", ["utf-8", "utf-8-sig", "utf-16"])
@pytest.mark.parametrize("arguments", [["-sa"], ["-sa", "-o", "a"]])
def test_lines_end_as_they_do_in_the_input(tmp_path, line_ending, encoding, arguments):
    text = line_ending.join(["a,b", "1,x", '2,"two\nlines"', ""])
    expected = text.encode("utf-8")
    assert piped(text.encode(encoding), *arguments) == expected
    path = tmp_path / "t.csv"
    path.write_bytes(text.encode(encoding))
    assert piped(b"", arguments[0], str(path), *arguments[1:]) == expected


def test_one_line_of_input_ends_with_a_plain_line_feed():
    assert piped(b"a,b", "-sa") == b"a,b\n"


def start(*arguments, **streams):
    """Start the real command without waiting for it."""
    return subprocess.Popen(
        [sys.executable, "-m", "datapy", *arguments],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        cwd=pathlib.Path(__file__).resolve().parent.parent,
        **streams,
    )


@pytest.mark.parametrize(
    "arguments, last_line",
    [
        (["-sa"], "5,5"),  # written as the file is read
        (["-sa", "-o", "n desc"], "5,5"),  # written from the temporary database
        (["-sa", "-w", "n < 3000"], "1,2,3"),  # stops before the bad last row
    ],
)
def test_a_reader_that_stops_early_ends_the_command_quietly(
    tmp_path, arguments, last_line
):
    path = tmp_path / "big.csv"
    lines = ["n,text"] + [f"{n},{'x' * 50}" for n in range(200_000)] + [last_line]
    path.write_text("\n".join(lines) + "\n")
    command = start(*arguments[:1], str(path), *arguments[1:])
    assert command.stdout.readline() == b"n,text\n"
    command.stdout.close()  # what `| head -1` does
    assert command.wait(timeout=60) == 0
    assert command.stderr.read() == b""
    command.stderr.close()


class ClosedPipe(io.StringIO):
    """Standard output whose reader has gone: nothing more can be flushed."""

    def flush(self):
        raise BrokenPipeError


def test_an_error_found_after_the_reader_left_is_not_reported(
    tmp_path, monkeypatch, capsys
):
    path = tmp_path / "t.csv"
    path.write_text("a,b\n1,2\n3,4,5\n")
    with monkeypatch.context() as patched:
        patched.setattr("sys.stdout", ClosedPipe())
        assert main(["-sa", str(path)]) == 0
        assert main(["-sa", str(path), "-k"]) == 0
    assert capsys.readouterr().err == ""


def test_what_counts_as_a_closed_pipe():
    from datapy.cli import _reader_went_away

    invalid = OSError(errno.EINVAL, "Invalid argument")
    assert _reader_went_away(BrokenPipeError(), windows=False)
    assert _reader_went_away(invalid, windows=True)
    assert not _reader_went_away(invalid, windows=False)
    assert not _reader_went_away(OSError(errno.ENOSPC, "disk full"), windows=True)


def test_other_output_errors_are_not_hidden(tmp_path, monkeypatch):
    class FullDisk(io.StringIO):
        def flush(self):
            raise OSError(errno.ENOSPC, "No space left on device")

    path = tmp_path / "t.csv"
    path.write_text("a\n1\n")
    monkeypatch.setattr("sys.stdout", FullDisk())
    with pytest.raises(OSError, match="No space left"):
        main(["-sa", str(path)])


def test_rows_are_written_before_the_input_ends():
    command = start("-sa", "-w", "n >= 0", stdin=subprocess.PIPE)
    data = b"n\n" + b"".join(b"%d\n" % n for n in range(20_000))
    ended = threading.Event()

    def feed():
        # Written from a thread: a pipe holds only a few kilobytes on Windows,
        # so the command waits for this test to read its output while this
        # test waits for the command to read its input.
        command.stdin.write(data)
        command.stdin.flush()  # more could follow: the pipe is still open
        ended.wait(timeout=60)
        command.stdin.close()

    first = []
    feeder = threading.Thread(target=feed)
    reader = threading.Thread(target=lambda: first.append(command.stdout.readline()))
    feeder.start()
    reader.start()
    reader.join(timeout=30)
    arrived = list(first)
    ended.set()
    reader.join()
    rest = command.stdout.read()  # let it finish writing
    feeder.join()
    assert command.wait(timeout=60) == 0
    command.stdout.close()
    command.stderr.close()
    assert arrived == [b"n\n"]
    assert rest.count(b"\n") == 20_000
