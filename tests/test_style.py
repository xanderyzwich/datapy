"""Formatting gate: the test suite fails if any file is not black-formatted."""

import pathlib
import subprocess
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parent.parent


def test_code_is_formatted_with_black():
    pytest.importorskip("black", reason="install the dev extra to check formatting")
    done = subprocess.run(
        [sys.executable, "-m", "black", "--check", "--diff", "--quiet", str(ROOT)],
        capture_output=True,
        text=True,
    )
    assert done.returncode == 0, f"run `black .` to fix:\n{done.stdout}{done.stderr}"
