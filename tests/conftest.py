"""Settings shared by every test."""

import pathlib

import pytest


@pytest.fixture(autouse=True)
def unix_test_files(monkeypatch):
    """Write test data with `\\n` line endings and as UTF-8, on every system.

    `Path.write_text` otherwise follows the system: on Windows it writes
    `\\r\\n` and the local code page. Datapy keeps a file's own line endings
    in its output, so a test that compares output with `"...\\n"` would then
    depend on where it runs. A test can still ask for something else by
    passing `newline=` or `encoding=`, or by writing bytes.
    """
    write_text = pathlib.Path.write_text

    def unix_write_text(self, data, encoding="utf-8", errors=None, newline="\n"):
        return write_text(self, data, encoding=encoding, errors=errors, newline=newline)

    monkeypatch.setattr(pathlib.Path, "write_text", unix_write_text)
