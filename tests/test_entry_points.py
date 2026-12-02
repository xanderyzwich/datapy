"""The package has two entry points: `datapy` for scripts, `datapy.cli` for the shell."""

import ast
import pathlib

import datapy

PACKAGE = pathlib.Path(datapy.__file__).parent


def test_public_names():
    for name in (
        "open",
        "query",
        "stream",
        "schema_of",
        "DataFile",
        "Result",
        "Schema",
        "Stream",
        "DatapyError",
        "__version__",
    ):
        assert hasattr(datapy, name)
    assert "open" not in datapy.__all__


def test_everything_but_the_entry_points_is_private():
    modules = {path.stem for path in PACKAGE.glob("*.py")}
    public = {name for name in modules if not name.startswith("_")}
    assert public == {"cli"}


def test_cli_uses_only_the_public_api():
    tree = ast.parse((PACKAGE / "cli.py").read_text())
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module:
            assert not node.module.startswith("datapy."), node.module
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert not alias.name.startswith("datapy."), alias.name
