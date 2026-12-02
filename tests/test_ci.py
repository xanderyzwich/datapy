"""The rules the workflows apply: what counts as a release, and which version may follow."""

import pathlib
import re
import sys

import pytest

TOOLS = pathlib.Path(__file__).resolve().parent.parent / "tools"
pytestmark = pytest.mark.skipif(
    not TOOLS.is_dir(), reason="tools are not part of this distribution"
)
sys.path.insert(0, str(TOOLS))

CHANGELOG = "# Changelog\n\n## 0.3.0\n\n- things\n\n## 0.2.0\n"


@pytest.fixture
def ci():
    import ci

    return ci


@pytest.mark.parametrize(
    "paths, package, site",
    [
        (["datapy/cli.py"], True, False),
        (["pyproject.toml"], True, False),
        (["docs/cli.md"], False, True),
        (["site/eleventy.config.js", "README.md"], False, True),
        (["datapy/cli.py", "docs/cli.md"], True, True),
        (
            ["tests/test_cli.py", ".github/workflows/main.yml", "AGENTS.md"],
            False,
            False,
        ),
        (["tools/ci.py"], False, False),
        (["datapy_notes.txt"], False, False),
    ],
)
def test_changed_paths_decide_what_is_deployed(ci, paths, package, site):
    assert ci.classify(paths) == {"package": package, "site": site}


@pytest.mark.parametrize("version", ["0.2.0", "1.0.0", "10.20.30"])
def test_valid_versions(ci, version):
    assert ci.parse(version) is not None


@pytest.mark.parametrize(
    "version", ["0.2", "1", "0.2.0rc1", "0.2.0.dev1", "v0.2.0", "01.2.3", "1.2.3.4", ""]
)
def test_versions_must_be_major_minor_patch(ci, version):
    assert ci.parse(version) is None
    assert "MAJOR.MINOR.PATCH" in ci.version_problems(version, "0.2.0", "", False)[0]


def test_next_versions(ci):
    assert ci.next_versions("0.2.7") == ["0.2.8", "0.3.0", "1.0.0"]


@pytest.mark.parametrize("new", ["0.2.1", "0.3.0", "1.0.0"])
def test_a_single_step_is_accepted(ci, new):
    changelog = f"## {new}\n"
    assert ci.version_problems(new, "0.2.0", changelog, False) == []


@pytest.mark.parametrize(
    "new, message",
    [
        ("0.2.0", "still 0.2.0"),
        ("0.2.2", "does not follow 0.2.0"),
        ("0.3.1", "does not follow 0.2.0"),
        ("0.1.9", "does not follow 0.2.0"),
        ("2.0.0", "does not follow 0.2.0"),
    ],
)
def test_other_steps_are_rejected(ci, new, message):
    problems = ci.version_problems(new, "0.2.0", f"## {new}\n", False)
    assert len(problems) == 1 and message in problems[0]


def test_the_first_release_has_no_base_to_follow(ci):
    assert ci.version_problems("0.2.0", None, CHANGELOG, False) == []


def test_a_version_already_on_pypi_is_rejected(ci):
    problems = ci.version_problems("0.3.0", "0.2.0", CHANGELOG, True)
    assert problems == ["version 0.3.0 is already on PyPI"]


def test_the_changelog_needs_a_section_for_the_version(ci):
    problems = ci.version_problems("0.2.1", "0.2.0", CHANGELOG, False)
    assert problems == ["CHANGELOG.md has no '## 0.2.1' section"]
    assert ci.version_problems("0.3.0", "0.2.0", "## 0.3.00\n", False) != []


def test_reading_the_version(ci):
    assert ci.read_version('"""doc"""\n\n__version__ = "1.2.3"\n') == "1.2.3"
    assert ci.read_version("nothing here") is None
    assert ci.parse(ci.current_version()) is not None


def test_the_summary_check_waits_for_every_other_check():
    """Branch protection requires only "All checks passed", so a job that it
    does not wait for would not be enforced at all."""
    workflow = (TOOLS.parent / ".github" / "workflows" / "pull-request.yml").read_text()
    workflow = workflow[workflow.index("\njobs:\n") :]
    jobs = re.findall(r"^  ([\w-]+):$", workflow, re.MULTILINE)
    needs = re.search(
        r"^  all-passed:\n(?:    .*\n)*?    needs: \[(.*)\]", workflow, re.M
    )
    assert "all-passed" in jobs and needs
    assert {job.strip() for job in needs.group(1).split(",")} == set(jobs) - {
        "all-passed"
    }
