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

Select every column with `-sa` and the file name:

```sh
$ datapy -sa people.csv
name,age,job
Ann,49,engineer
Bob,7,student
```

Narrow it down by adding the rest of the statement, in one set of quotes:

```sh
$ datapy -sa people.csv 'where age > 40 order by name'
name,age,job
Ann,49,engineer
```

Choose columns with `-s`, by header name or by position (`$1` is the first
column):

```sh
$ datapy -s name,job people.csv 'where age > 40'
name,job
Ann,engineer

$ datapy -s '$1' people.csv 'where $2 < 18'
name
Bob
```

Or pass a whole statement as one quoted argument:

```sh
$ datapy 'select name, job from people.csv where age > 40'
name,job
Ann,engineer
```

### The three forms

```
datapy -sa FILE ['CLAUSES']
datapy -s COLUMNS FILE ['CLAUSES']
datapy 'STATEMENT'
```

`CLAUSES` is everything after the file (`where`, `order by`, `group by`,
`having`, `limit`) and must be a single quoted argument. The quotes matter:
without them the shell treats `>` and `<` as redirects and expands `*` and
`$1` before datapy sees them. Single quotes are safest. Use double quotes when
the clause contains a text value:

```sh
datapy -sa people.csv "where name = 'Ann'"
```

Flags follow the `tar` pattern: `-s` is the operation and `-a` modifies it, so
`-sa`, `-as` and `--select --all` are the same. Use `-` as the file name to
read standard input:

```sh
cat people.csv | datapy -sa - 'where age > 40'
```

`datapy --help` lists every flag, as does the
[command line reference](docs/cli.md).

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

Problems with a file or a statement raise `datapy.DatapyError`. The
[Python API reference](docs/python-api.md) has the details.

## What a query can do

One `select` statement against one file. The statement is run by SQLite, so
`where`, `order by`, `group by`, `limit` and SQLite's built-in functions all
work. A column is treated as numeric when every value in it is a number, so
`age > 40` compares numbers rather than text.

See [what a query can do](docs/sql-support.md) for the full rules and limits.

## Development

See [CONTRIBUTING.md](CONTRIBUTING.md) for setup, the code layout and the
checks that run before a release. Changes are listed in
[CHANGELOG.md](CHANGELOG.md).

Want to contribute? Great!

This project was originated as a way to bring a community together for Hacktoberfest. I'm glad to have community involvement and help others to understand databases on a more basic level.

## License

Apache 2.0
