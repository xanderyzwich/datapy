"""The documentation is checked against the code so the two cannot drift."""

import doctest
import pathlib
import re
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


#: Text that is meant for agents or the maintainer, never for readers of the
#: public site. AGENTS.md is the place for it, and it is not published.
PRIVATE = ("AGENTS.md", "AI coding agent", "Co-Authored-By", "/home/", "/mnt/")


def published_files():
    """The files the site renders, from PAGES in site/eleventy.config.js."""
    config = ROOT / "site" / "eleventy.config.js"
    if not config.is_file():
        pytest.skip("the site is not part of this distribution")
    pages = re.search(r"const PAGES = \{(.*?)\n\};", config.read_text(), re.S)
    return re.findall(r'"([^"]+\.md)":', pages.group(1))


def test_every_published_page_exists_and_is_listed():
    files = published_files()
    assert "README.md" in files and "docs/README.md" in files
    for name in files:
        assert (ROOT / name).is_file(), name
    # Every hand-written or generated page in docs/ is published.
    for page in DOCS.glob("*.md"):
        assert f"docs/{page.name}" in files, page.name


@pytest.mark.parametrize("marker", PRIVATE)
def test_published_text_is_for_readers(marker):
    for name in published_files():
        text = (ROOT / name).read_text(encoding="utf-8")
        assert marker not in text, f"{name} is published, but mentions {marker!r}"
