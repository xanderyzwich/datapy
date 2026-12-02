# Datapy documentation

| Page | What it covers | Maintained |
|---|---|---|
| [Command line reference](cli.md) | every flag, with examples and exit statuses | generated from `datapy/cli.py` |
| [Python API reference](python-api.md) | every public name and its arguments | generated from the docstrings in `datapy/` |
| [What a query can do](sql-support.md) | supported SQL, column types, schemas, limits | by hand; its examples run as tests |
| [Large files, pipes and memory](performance.md) | streaming, how types are sampled, measurements | by hand; figures from `tools/benchmark.py` |

The generated pages are rebuilt with `python tools/gendocs.py`. The test suite
fails if they are out of date, so they cannot drift from the code. See
[CONTRIBUTING.md](../CONTRIBUTING.md).
