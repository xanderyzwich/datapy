# Changelog

## 0.3.1

### Fixed

- Decimals with more than 15 significant digits, such as
  `1.1234567890123456` and `1.1234567890123457`, are compared exactly
  instead of as a 64-bit float, which rounded them onto one another. Only
  columns whose first 1,000 rows need it pay for the slower comparison.

## 0.3.0

### Added

- `datapy.schema_of()` describes a file's columns and their types as a
  `datapy.Schema`, which can be saved as JSON, edited, and loaded again
  with `Schema.load()`.
- `schema=` on `datapy.open()`, `datapy.query()` and `datapy.stream()`
  reads a file with the schema's column types instead of guessing them from
  its first 1,000 rows, and with its delimiter and header. The file's
  columns must match the schema's, in any order.
- With a schema, a numeric column selected on its own comes back to Python as
  an `int` or a `decimal.Decimal` (which keeps the written form, such as
  `Decimal("10.50")`), and a value that is not a number as `None`.
  `typed=False` keeps strings; `typed=True` gives numbers without a schema.
- `datapy --schema-of FILE SCHEMA` writes FILE's schema to the file SCHEMA,
  or prints it when SCHEMA is `-`. It will not replace an existing file
  without `--force`, nor write over the data file.
- `--schema SCHEMA` reads a file with a saved schema's types, delimiter and
  header. Values are still written out exactly as they are in the file.

### Changed

- A value that is not a number in a numeric column (an `N/A` after the first
  1,000 rows, say) is treated as empty when comparing, sorting and
  calculating. It used to sort above every number, so `-w 'age > 60'`
  matched it and `max(age)` could return it. It is still returned as
  written. The command line reports how many there were; in Python the count
  is `unfit` on the result.

## 0.2.2

### Fixed

- `datapy -s people.csv`, with the columns forgotten, now says so. When run
  from a script it used to wait for piped input or report that standard
  input was empty.
- `datapy ... | head` ends quietly in every case. If the file had a problem
  further on, closing the pipe early could end in a traceback.
- The tests now run on Windows and macOS as well as Linux.

### Changed

- Output lines end the way the input's lines do. A file with Windows line
  endings (`\r\n`) used to come out with `\n` on Linux and macOS, and on
  Windows every line ending was translated, which could double a line
  break inside a quoted field. `Stream.line_ending` gives the ending found.

## 0.2.1

### Fixed

- A column you select is returned exactly as it is written in the file.
  Numeric columns used to be converted, so `10.50` came back as `10.5`, `3`
  in a column of decimals as `3.0`, `+5` as `5`, and a leading zero after the
  first 1,000 rows was dropped. Filtering, sorting and arithmetic still use
  the number. In Python a selected column is now a string; select `age + 0`
  for a number.
- Whole numbers too large for 64 bits, such as 20-digit ids, are returned
  and compared exactly. They used to be rounded, so two different ids could
  come back as the same value.
- Files that are not UTF-8 can be read. A byte that is not valid UTF-8 is
  read as Windows-1252, the encoding Excel writes, and Excel's "Unicode
  Text" (UTF-16) is recognised. Such a file used to stop the query.
- Piped input is decoded the same way as a file. It used to follow the
  locale: non-UTF-8 bytes crashed with a traceback, and a byte-order mark
  made the first column impossible to name. Output is always UTF-8.
- A row with too few fields stops the query, as one with too many already
  did. It used to be filled out with empty values, which hid a broken line.
  `-k` / `--skip-bad-rows` (`skip_bad_rows=True` in Python) leaves out rows
  with the wrong number of fields and reports how many.

- `is distinct from` and a comment containing the word `from` are no longer
  mistaken for a second file. Comments in a statement are now ignored.
- An empty field is `null` in every column. Before, it was `null` in a numeric
  column and an empty string in a text column, so neither `is null` nor
  `= ''` found every blank. A column compared with `''` now means `is null`.

## 0.2.0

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
- Works in pipelines and on files larger than memory. Queries that pick
  columns and filter rows are streamed in a small, fixed amount of memory and
  stop reading as soon as they have enough rows; queries that sort, group or
  count use a temporary database on disk.
- The file can be left out when input is piped in.
- `datapy.stream()` and `DataFile.stream()` return rows one at a time.
- `-t` / `text=` keeps a column as text when it only looks numeric.
- `-` as the file name reads standard input.
- `datapy.open()` for querying a file from a script inside a `with` block, and
  `datapy.query()` for a single query.
- Columns can be referenced by header name or by position (`$1`, `$2`...).
- Numeric columns are detected from the first 1,000 rows, so comparisons on
  them are numeric.
- Queries are read-only: only `select` statements are accepted.

- The tests now run on Windows and macOS as well as Linux.

### Changed

- Packaging moved from `setup.py` to `pyproject.toml`. Python 3.10 or newer is
  required. There are still no runtime dependencies.
