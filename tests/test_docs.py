"""The documentation is checked against the code so the two cannot drift."""

import doctest
import pathlib
import subprocess
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parent.parent
DOCS = ROOT / "docs"

pytestmark = pytest.mark.skipif(
    not DOCS.is_dir(), reason="docs are not part of this distribution"
)


def test_generated_docs_are_up_to_date():
    done = subprocess.run(
        [sys.executable, str(ROOT / "tools" / "gendocs.py"), "--check"],
        capture_output=True,
        text=True,
    )
    assert done.returncode == 0, done.stderr


def test_examples_in_sql_support(monkeypatch):
    monkeypatch.chdir(DOCS)
    results = doctest.testfile(
        str(DOCS / "sql-support.md"),
        module_relative=False,
        optionflags=doctest.ELLIPSIS,
    )
    assert results.attempted > 5
    assert results.failed == 0


def test_every_doc_page_is_linked_from_the_index():
    index = (DOCS / "README.md").read_text()
    for page in DOCS.glob("*.md"):
        if page.name != "README.md":
            assert f"({page.name})" in index, page.name
