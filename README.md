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

| Flag | Meaning |
|---|---|
| `-a`, `--all` | start the query with `select *`, so you begin at `from` |
| `-s`, `--select` | start the query with `select` |
| `-f`, `--file` | query a data file directly (currently the only mode, and the default) |
| `-d`, `--delimiter` | field delimiter, e.g. `-d ';'` or `-d '\t'` (default `,`) |
| `--no-header` | the first line is data; columns are `$1`, `$2`, ... |

Short flags combine, so these are equivalent:

```sh
datapy --file --all from people.csv where age '>' 40
datapy -fa from people.csv where age '>' 40
```

### What a query can do

One file per query. The statement is run by SQLite, so `where`, `order by`,
`group by`, `limit` and SQLite's built-in functions all work. Only `select`
statements are allowed.

A column is treated as numeric when every value in it is a number, so
`age > 40` compares numbers rather than text. Values with leading zeros, such
as zip codes, stay text.

### From Python

```python
import datapy

for row in datapy.query("select name, age from people.csv where age > 40"):
    print(row["name"], row[1])
```

## Development

```sh
pip install -e '.[dev]'
pytest
```

Want to contribute? Great!

This project was originated as a way to bring a community together for Hacktoberfest. I'm glad to have community involvement and help others to understand databases on a more basic level.

## License

Apache 2.0
