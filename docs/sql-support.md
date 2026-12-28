# What a query can do

The examples on this page are run by the test suite against
[people.csv](people.csv):

```
name,age,job,zip
Ann,49,engineer,01234
Bob,7,student,30301
Cy,101,retired,99501
```

They use the Python API, but every statement works unchanged on the command
line.

```python
>>> import datapy
>>> people = datapy.open("people.csv")
>>> def show(statement):
...     return [tuple(row) for row in people.query(statement)]

```

## Statements

A query is one `select` statement naming one file. It is run by SQLite, so
`where`, `order by`, `group by`, `limit`, expressions and SQLite's built-in
functions all work.

```python
>>> show("select name, age from people.csv where age > 40 order by age desc")
[('Cy', '101'), ('Ann', '49')]
>>> show("select count(*), max(age) from people.csv")
[(3, 101)]
>>> show("select upper(name) from people.csv where job like '%ent' limit 1")
[('BOB',)]

```

Anything other than a `select` is refused, so a query can never change your
file or write anything else to disk.

```python
>>> show("delete from people.csv")
Traceback (most recent call last):
    ...
datapy.DatapyError: only select statements are supported

```

## Columns

Refer to a column by its header name or by its position. `$1` is the first
column.

```python
>>> show("select $1, job from people.csv where $2 < 18")
[('Bob', 'student')]

```

For a file without a header line, open it with `header=False` (`-H` on the
command line). Its columns are then named `$1`, `$2` and so on.

Header names are matched without regard to case, and a file with two columns
of the same name is rejected. A header name containing spaces or punctuation
needs double quotes in the statement: `select "first name" from ...`.

## Column types

Every value in a text file starts as text. Datapy looks at the first 1,000
rows of each column and compares it as a number only when every non-empty
value there is one:

| Values in the column | Compared as |
|---|---|
| all whole numbers, e.g. `7`, `-12` | integer |
| all numbers, some with a decimal point or exponent, e.g. `2.5`, `1e3` | real |
| all whole numbers, some too large for 64 bits (more than 18 digits) | number, compared exactly |
| all numbers, some with more than 15 significant digits | decimal, compared exactly |
| anything else | text |

So `where`, `order by` and arithmetic on a numeric column are numeric. As
text, `"7"` would sort after `"49"`:

```python
>>> show("select name from people.csv where age > 40 order by age")
[('Ann',), ('Cy',)]

```

A number with a leading zero, such as a zip code, is compared as text.

A column of very long whole numbers, such as 20-digit ids, is compared digit
for digit rather than rounded. Sorting or grouping by such a column is slower
than by an ordinary number.

A decimal column with more than 15 significant digits, such as
`1.1234567890123456`, is compared as a `decimal.Decimal` rather than a float,
so two values a float would round onto one another stay distinct. Sorting or
grouping by such a column is slower than by an ordinary number.

A value that is not a number, in a column that is numeric in its first 1,000
rows (an `N/A` on row 5,000, say), is treated as empty when comparing,
sorting and calculating, so `age > 60` never matches it. It is still returned
as written. The command line reports how many it found; in Python the count
is `unfit` on the result.

If a column only looks numeric in its first 1,000 rows, compare it as text
with `-t` on the command line or `text=` in Python:

```python
>>> with datapy.open("people.csv", text=["age"]) as as_text:
...     [tuple(row) for row in as_text.query("select age from people order by age")]
[('101',), ('49',), ('7',)]

```

## What comes back

A column you select comes back exactly as it is written in the file, whatever
it is compared as. A price of `10.50` stays `10.50`, and an id keeps its
leading zeros. In Python these values are strings:

```python
>>> show("select name, age, zip from people.csv where age > 40 order by age")
[('Ann', '49', '01234'), ('Cy', '101', '99501')]

```

A value that is worked out is a number:

```python
>>> show("select age + 1, age * 1.5 from people.csv where name = 'Bob'")
[(8, 10.5)]
>>> show("select max(age), count(*) from people.csv")
[(101, 3)]

```

So to get a column as a number in Python, select `age + 0`, or convert the
string yourself.

Two kinds of statement return numeric columns as numbers instead: one that
combines selects with `union`, `intersect` or `except`, and one that selects
from a subquery.

## Empty fields

A csv file has no way to write "no value", so an empty field is read as
`null` in every column. Find them with `is null`. Because `null` never equals anything, a column compared
with `''` is read the same way: `job = ''` means `job is null`, and
`job != ''` means `job is not null`.

## Rows with the wrong number of fields

Every row must have exactly one field per column. A row with more or fewer
stops the query with the line number, because its values can no longer be
matched to columns. A comma inside a quoted field is part of that field, not
a new one, and blank lines are ignored.

To carry on past such rows, use `-k` (`--skip-bad-rows`) on the command line,
which reports how many were left out, or `skip_bad_rows=True` in Python,
where the count is in `skipped`.

## Naming the file

The file goes in the `from` clause. Put the name in double quotes if it
contains spaces. The name `-` means standard input.

With `datapy.open()` the file is already chosen, so the `from` clause may use
the path it was opened with, the file name, or the name without its extension:

```python
>>> show("select count(*) from people")
[(3,)]
>>> people.close()

```

## Schemas

A schema says what each column of a file is, so that its types are declared
rather than guessed from the first 1,000 rows. Make one from a file, edit it
if the first rows were not typical, and reuse it for that file or for every
file of the same shape, such as a monthly export:

```sh
datapy --schema-of orders-2026-11.csv orders.json
datapy -sa orders-2026-12.csv --schema orders.json -w 'amount > 990'
```

`--schema-of` will not replace an existing file without `--force`; `-` as
the file name prints the schema instead. A saved schema is JSON with one
column to a line:

```json
{
  "delimiter": ",",
  "header": true,
  "columns": [
    {"name": "id", "type": "integer"},
    {"name": "amount", "type": "decimal"},
    {"name": "zip", "type": "text"}
  ]
}
```

The types are `text`, `integer` (a whole number of any size) and `decimal`.
The file's columns must be the schema's, in any order. For a file without a
header line (`"header": false`) the schema names the columns.

In Python, `datapy.schema_of()` makes a schema and `schema=` uses one, as a
`Schema`, a dict, or the file name of a saved one. With a schema, a numeric
column selected on its own comes back as a number: an `int`, or a
`decimal.Decimal` that keeps the written form. A value that is not a number
comes back as `None`.

```python
>>> schema = datapy.schema_of("people.csv")
>>> schema.columns
{'name': 'text', 'age': 'integer', 'job': 'text', 'zip': 'text'}
>>> with datapy.open("people.csv", schema=schema) as typed:
...     [tuple(row) for row in typed.query("select name, age from people where age > 40")]
[('Ann', 49), ('Cy', 101)]

```

Pass `typed=False` to keep strings. On the command line values are always
written out as they are in the file.

## Limits

- One file per query. Joins across files are not supported yet.
- Memory use does not grow with the file, but a query that sorts, groups or
  counts needs temporary disk space about the size of the file. See
  [large files, pipes and memory](performance.md).
- Without a schema, column types are decided from the first 1,000 rows.
- Files and piped input are read as UTF-8. A byte that is not valid UTF-8 is
  read as Windows-1252, which is what Excel writes, so those files work too;
  a file in some other older encoding will come out with wrong characters
  rather than an error. Excel's "Unicode Text" (UTF-16) is recognised.
  Output is always UTF-8.
- Output lines end the way the input's first line does: `\n`, or `\r\n` for
  a file made on Windows.
- The delimiter is a single character.
