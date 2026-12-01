"""
The decisions the GitHub workflows make, in one testable place.

    python tools/ci.py changes BASE HEAD   which deploy targets a change touches
    python tools/ci.py version BASE        is the version bump valid?
    python tools/ci.py published           is this version already on PyPI?

`changes` and `published` write `name=true|false` lines to the file named by
$GITHUB_OUTPUT when it is set, and always print them. Standard library only.
"""

from __future__ import annotations

import os
import pathlib
import re
import subprocess
import sys
import urllib.error
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parent.parent
VERSION_FILE = "datapy/__init__.py"

#: A change under any of these is a change to the published package, so it
#: needs a new version and is released to PyPI when merged.
PACKAGE_PATHS = ("datapy/", "pyproject.toml", "MANIFEST.in", "LICENSE.txt")

#: A change under any of these is a change to the documentation site, so the
#: site is rebuilt and deployed when it is merged.
SITE_PATHS = ("docs/", "site/", "README.md", "CHANGELOG.md", "CONTRIBUTING.md")

_VERSION = re.compile(r'^__version__ = "([^"]*)"', re.MULTILINE)
_SEMVER = re.compile(r"(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)")


def touches(paths: list[str], prefixes: tuple[str, ...]) -> bool:
    return any(
        path == prefix or (prefix.endswith("/") and path.startswith(prefix))
        for path in paths
        for prefix in prefixes
    )


def classify(paths: list[str]) -> dict[str, bool]:
    """Which deploy targets a list of changed paths affects."""
    return {
        "package": touches(paths, PACKAGE_PATHS),
        "site": touches(paths, SITE_PATHS),
    }


def read_version(text: str):
    match = _VERSION.search(text)
    return match.group(1) if match else None


def parse(version: str):
    """Return (major, minor, patch), or None if it is not MAJOR.MINOR.PATCH."""
    match = _SEMVER.fullmatch(version or "")
    return tuple(int(part) for part in match.groups()) if match else None


def next_versions(version: str) -> list[str]:
    major, minor, patch = parse(version)
    return [
        f"{major}.{minor}.{patch + 1}",
        f"{major}.{minor + 1}.0",
        f"{major + 1}.0.0",
    ]


def version_problems(new: str, base, changelog: str, on_pypi: bool) -> list[str]:
    """Everything wrong with releasing `new` on top of `base`; empty if nothing."""
    if parse(new) is None:
        return [f"version {new!r} is not MAJOR.MINOR.PATCH, e.g. 1.4.2"]
    problems = []
    if base is not None and parse(base) is not None:
        allowed = next_versions(base)
        if new == base:
            problems.append(
                f"the package changed but the version is still {base}: raise "
                f"__version__ in {VERSION_FILE} to one of {', '.join(allowed)}"
            )
        elif new not in allowed:
            problems.append(
                f"{new} does not follow {base}: the next version must be one of "
                f"{', '.join(allowed)}"
            )
    if on_pypi:
        problems.append(f"version {new} is already on PyPI")
    if not re.search(rf"^## {re.escape(new)}\b", changelog, re.MULTILINE):
        problems.append(f"CHANGELOG.md has no '## {new}' section")
    return problems


def on_pypi(version: str) -> bool:
    url = f"https://pypi.org/pypi/datapy/{version}/json"
    try:
        with urllib.request.urlopen(url, timeout=30):
            return True
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return False
        raise


def _git(*args: str) -> str:
    done = subprocess.run(
        ["git", *args], cwd=ROOT, capture_output=True, text=True, check=False
    )
    return done.stdout if done.returncode == 0 else ""


def _output(values: dict[str, bool]) -> None:
    lines = [f"{name}={str(value).lower()}" for name, value in values.items()]
    print("\n".join(lines))
    if os.environ.get("GITHUB_OUTPUT"):
        with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as out:
            out.write("\n".join(lines) + "\n")


def current_version() -> str:
    return read_version((ROOT / VERSION_FILE).read_text(encoding="utf-8"))


def main(argv: list[str]) -> int:
    command, args = (argv[0], argv[1:]) if argv else ("", [])
    if command == "changes" and len(args) == 2:
        base, head = args
        if set(base) <= {"0"}:  # no previous commit: treat everything as changed
            _output({"package": True, "site": True})
            return 0
        paths = _git("diff", "--name-only", base, head).split()
        _output(classify(paths))
        return 0
    if command == "version" and len(args) == 1:
        new = current_version()
        base = read_version(_git("show", f"{args[0]}:{VERSION_FILE}"))
        changelog = (ROOT / "CHANGELOG.md").read_text(encoding="utf-8")
        problems = version_problems(
            new, base, changelog, parse(new) is not None and on_pypi(new)
        )
        for problem in problems:
            print(f"::error::{problem}")
        if not problems:
            print(
                f"version {new} is a valid release after {base or 'no earlier version'}"
            )
        return 1 if problems else 0
    if command == "published" and not args:
        version = current_version()
        _output({"published": on_pypi(version)})
        print(f"version={version}")
        if os.environ.get("GITHUB_OUTPUT"):
            with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as out:
                out.write(f"version={version}\n")
        return 0
    print(__doc__.strip(), file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
