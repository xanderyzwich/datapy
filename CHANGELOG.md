# Changelog

## 0.2.0 (unreleased)

The first working release. Version 0.1 on PyPI was an empty placeholder.

### Added

- Query a csv file from the command line by building the query from flags:
  `datapy -sa people.csv -w 'age > 40' -o name`. `-s` selects columns, `-a`
  all of them, `-w` filters, `-o` sorts, `-g` groups and `-l` limits. The
  flags work in any order.
- `-q` takes everything from `where` onward as one SQL string, and a whole
  statement can be passed as a single argument:
  `datapy 'select name from people.csv where age > 40'`.
- `-d` sets the delimiter and `-H` reads files without a header line.
- `-` as the file name reads standard input.
- `datapy.open()` for querying a file from a script inside a `with` block, and
  `datapy.query()` for a single query.
- Columns can be referenced by header name or by position (`$1`, `$2`...).
- Numeric columns are detected, so comparisons on them are numeric.
- Queries are read-only: only `select` statements are accepted.

### Changed

- Packaging moved from `setup.py` to `pyproject.toml`. Python 3.9 or newer is
  required. There are still no runtime dependencies.
