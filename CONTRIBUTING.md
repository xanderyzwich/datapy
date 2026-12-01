# Contributing

## Setup

```sh
python -m venv .venv
. .venv/bin/activate
pip install -e '.[dev]'
```

The `dev` extra installs pytest, black and build. Datapy itself has no runtime
dependencies, and that should stay true: anything a change needs at run time
has to come from the Python standard library.

## Before you commit

```sh
black .                    # format
python tools/gendocs.py    # rebuild the generated docs
pytest                     # tests, formatting check and docs checks
```

`pytest` fails if any file is not black-formatted, if a generated doc is out of
date, or if an example in the hand-written docs no longer produces the output
shown. To have black run on every commit, `pip install pre-commit` and run
`pre-commit install`.

AI coding agents should read [AGENTS.md](AGENTS.md) first: it lists the
decisions that are settled and the process to follow.

## How the code is laid out

| Path | Role |
|---|---|
| `datapy/__init__.py` | the entry point for Python code: the public names and nothing else |
| `datapy/cli.py` | the entry point for the command line |
| `datapy/__main__.py` | lets `python -m datapy` reach the command line |
| `datapy/_*.py` | internals, free to change |
| `tests/` | the test suite |
| `docs/` | markdown documentation |
| `tools/gendocs.py` | builds the generated docs |
| `tools/benchmark.py` | times datapy against awk on a large generated file |

Two rules, both enforced by `tests/test_entry_points.py`:

1. `cli.py` and `__init__.py` are the only modules without a leading underscore.
2. `cli.py` imports only from the public `datapy` package, so the command line
   can never do something a script cannot.

## Documentation

- A docstring on a public name is its documentation. `docs/python-api.md` is
  generated from the docstrings, so write them in markdown.
- The help text of a flag in `cli.py` is its documentation. `docs/cli.md` is
  generated from the argument parser.
- `docs/sql-support.md` is written by hand. Its `>>>` examples are run as
  tests, against `docs/people.csv`.
- Add a line to `CHANGELOG.md` for anything a user would notice.

## Command line conventions

Flags follow the `tar` pattern: exactly one operation flag (`-s` select) plus
modifiers that combine with it (`-sa`). A new operation gets its own letter; a
new option that changes how an operation behaves is a modifier. Every flag has
a long form.

The file is always its own argument. Each part of a query is its own flag
followed by one value (`-w 'age > 40'`), and those flags work in any order, so
someone who does not know SQL never has to get clause order right. Anything
containing SQL is a single quoted string; datapy never stitches loose words
into SQL, so the shell cannot reinterpret `>`, `*` or `$1` halfway through a
query. `-q` and the whole-statement form are the escape hatches for SQL the
flags do not cover.

Results go to standard output and errors to standard error. Exit status 1
means the query or file was invalid, 2 means the command itself was used
wrongly.

## Releasing

Releases are published by `.github/workflows/ci.yml`, never from a laptop, so
nothing reaches PyPI without passing the formatting, docs and test checks.

1. Set `__version__` in `datapy/__init__.py` and date the entry in
   `CHANGELOG.md`.
2. Merge to `master`.
3. Publish a GitHub release whose tag is `v` plus the version, e.g. `v0.2.0`.

The workflow uses PyPI trusted publishing, which needs a one-time setup: on
PyPI, add this repository and the `ci.yml` workflow as a trusted publisher for
the `datapy` project, with the environment name `pypi`.
