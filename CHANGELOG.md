# Changelog

## 0.2.0 (unreleased)

The first working release. Version 0.1 on PyPI was an empty placeholder.

### Added

- Query a csv file from the command line, in three forms:
  - `datapy -sa people.csv 'where age > 40'` selects all columns;
  - `datapy -s name,job people.csv 'where age > 40'` selects some;
  - `datapy 'select name from people.csv where age > 40'` runs a whole
    statement.
- Command line flags in the `tar` style: `-s` to select, `-a` for all columns,
  `-d` for the delimiter, `-H` for files without a header line.
- `-` as the file name reads standard input.
- `datapy.open()` for querying a file from a script inside a `with` block, and
  `datapy.query()` for a single query.
- Columns can be referenced by header name or by position (`$1`, `$2`...).
- Numeric columns are detected, so comparisons on them are numeric.
- Queries are read-only: only `select` statements are accepted.

### Changed

- Packaging moved from `setup.py` to `pyproject.toml`. Python 3.9 or newer is
  required. There are still no runtime dependencies.
