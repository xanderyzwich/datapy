# Datapy

An intuitive lightweight file based database and query tool.

  - Query csv files with SQL, without setting up a database
  - No dependencies outside the Python standard library
  - Read-only: your data files are never modified

## Installation

Datapy needs Python 3.9 or newer.

```sh
pip install datapy
```

## Usage

Given `people.csv`:

```
name,age,job
Ann,49,engineer
Bob,7,student
```

Name the file in the `from` clause and query it:

```sh
$ datapy 'select name, job from people.csv where age > 40'
name,job
Ann,engineer
```

Columns can be referenced by header name or by position (`$1` is the first column):

```sh
$ datapy 'select $1 from people.csv where $2 < 18'
name
Bob
```

Quote the query so your shell does not expand `*` or `$1` before datapy sees
it. Single quotes around the whole query are safest; if the query contains a
text value, put the query in double quotes instead and escape any `$`:

```sh
datapy "select * from people.csv where name = 'Ann'"
datapy "select \$2 from people.csv where \$1 = 'Ann'"
```

### Options

Flags follow the `tar` pattern: one operation flag plus modifiers, and short
flags combine.

| Flag | Meaning |
|---|---|
| `-s`, `--select` | operation: select. The query starts after the word `select` |
| `-a`, `--all` | with `-s`, select all columns. The query starts at `from` |
| `-f`, `--file` | query a data file directly (currently the only mode, and the default) |
| `-d`, `--delimiter` | field delimiter, e.g. `-d ';'` or `-d '\t'` (default `,`) |
| `-H`, `--no-header` | the first line is data; columns are `$1`, `$2`, ... |
| `-h`, `--help` | show the help and exit |
| `-V`, `--version` | show the version and exit |

These are equivalent:

```sh
datapy 'select * from people.csv where age > 40'
datapy --select --all from people.csv where age '>' 40
datapy -sa from people.csv where age '>' 40
```

Use `-` as the file name to read standard input:

```sh
cat people.csv | datapy -sa from - where 'age > 40'
```

The exit status is 0 on success, 1 if the query or file is invalid, and 2 on
a usage error. Errors go to standard error.

### What a query can do

One file per query. The statement is run by SQLite, so `where`, `order by`,
`group by`, `limit` and SQLite's built-in functions all work. Only `select`
statements are allowed.

A column is treated as numeric when every value in it is a number, so
`age > 40` compares numbers rather than text. Values with leading zeros, such
as zip codes, stay text.

### From Python

Open a file in a `with` block and query it as often as you like. The file is
read once, when it is opened:

```python
import datapy

with datapy.open("people.csv") as people:
    print(people.columns)                      # ['name', 'age', 'job']

    for row in people.query("select name, age from people.csv where age > 40"):
        print(row["name"], row[1])             # by column name or position

    minors = people.query("select $1 from people where $2 < 18")
    print(len(minors))
```

Statements are the same ones the command line accepts. Inside the block the
`from` clause can name the file by its path, its file name (`people.csv`) or
just its name without the extension (`people`).

`datapy.open` takes the same options as the command line:

```python
with datapy.open("export.txt", header=False, delimiter=";") as data:
    data.query("select $1 from export where $2 > 100")
```

For a single query there is a one-line form that opens the file named in the
statement:

```python
rows = datapy.query("select name from people.csv where age > 40")
```

Problems with a file or a statement raise `datapy.DatapyError`.

## Development

```sh
pip install -e '.[dev]'
pytest
```

Want to contribute? Great!

This project was originated as a way to bring a community together for Hacktoberfest. I'm glad to have community involvement and help others to understand databases on a more basic level.

## License

Apache 2.0
