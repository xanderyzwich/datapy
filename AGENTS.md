# Guidance for AI agents working on datapy

Read this before changing anything. It records decisions the maintainer has
already made and the process every change follows. If a request conflicts with
something here, say so and ask rather than quietly working around it.
[CONTRIBUTING.md](CONTRIBUTING.md) has the setup commands and code layout;
this file does not repeat them.

## What datapy is for

An approachable alternative to `grep` and `awk` for delimited files: someone
who does not know SQL or awk syntax should be able to filter, sort and count a
csv file, including a very large one, from the shell or from a Python script.
When a choice comes up, prefer predictable and easy to guess over fast or
clever.

## Decisions that are settled

Do not reopen these without the maintainer asking.

### Product

- **No runtime dependencies.** Only the Python standard library. Development
  tools go in the `dev` extra.
- **Read-only.** Only `select` statements run. Datapy never modifies a data
  file. The one file it writes is a schema, and only to a name the user
  gives (`--schema-of FILE SCHEMA`, `Schema.save()`): never over an existing
  file without `--force`, and never over the data file.
- **SQLite is the engine.** Statements are executed by the standard library's
  `sqlite3`, not by a hand-written evaluator.
- **One file per query.** Joins across files are not supported yet.

### Structure

- **Two entry points.** `datapy/__init__.py` for Python code and
  `datapy/cli.py` for the command line. Every other module starts with an
  underscore.
- **The command line uses only the public API.** `cli.py` imports from
  `datapy`, never from `datapy._*`. If the command line needs something new,
  add it to the public API first.

### Command line contract

- **`tar`-style flags.** One operation flag (`-s`) plus modifiers that combine
  with it (`-sa`). Every flag has a long form.
- **Each part of a query is a flag followed by one value**: `-w`, `-g`, `-o`,
  `-l`. They work in any order, so users never need to know SQL clause order.
- **The file is its own argument**, and may be left out when input is piped.
- **Anything containing SQL is one quoted argument.** Datapy never joins loose
  words into SQL, because the shell would reinterpret `>`, `*` and `$1`.
- **`-q` and a whole-statement argument are the escape hatches** for SQL the
  flags do not cover. Do not add a second way to do what a flag already does.
- **Standard behaviour**: `--help`, `--version`, results on standard output,
  errors on standard error, exit 1 for a bad query or file, exit 2 for wrong
  usage.

### Large files and pipes

- **Memory must not grow with the file.** Never read a whole file, or a whole
  result, into memory on the command line path.
- **Row-by-row statements are streamed; everything else is loaded into a
  temporary on-disk database.** The check that decides must stay conservative:
  if a statement is not provably row-by-row, load it. Both paths must return
  identical rows, and `tests/test_stream.py` compares them.
- **Column types come from the first 1,000 rows**, with `-t` / `text=` to
  compare a column as text. Do not switch to typing each value on its own
  (the awk behaviour) or to reading the file twice.
- **A selected column is returned exactly as it is written in the file.** The
  type only decides how a column is compared, sorted and calculated with. A
  numeric column is stored as text, plus a number column when the statement
  works with it; `rewrite` in `_statement.py` decides which. Never return a
  converted value for a plain column, on either entry point.
- **Input is UTF-8, with Windows-1252 for any byte that is not**, decided a
  byte at a time by a decoding error handler so that clean input costs
  nothing. Files and standard input are decoded by the same code, never by
  the locale. Output is UTF-8, and its lines end the way the input's first
  line does; standard output is never allowed to translate them. Do not add encoding detection that reads
  ahead or scans the file.
- **A row must have one field per column.** Too few or too many stops the
  query; `-k` / `skip_bad_rows` skips and counts such rows. Never pad or
  truncate a row to make it fit.
- **A value that is not a number in a numeric column is empty in the number
  form**, so it never matches a comparison or sorts among numbers, and it is
  counted (`unfit`) and reported. Its text form is unchanged.
- **An empty field is null in every column**, and a column compared with `''`
  is read as `is null`.
- **Statements are read through the tokenizer in `_statement.py`.** Do not
  add a regular expression over raw statement text.
- **Speed is secondary to predictability**, but measure before and after any
  change to the read or query path with `python tools/benchmark.py`.

### Versions and releases

- **Versions are `MAJOR.MINOR.PATCH`**, no suffixes, raised one step at a
  time. The only place the version is written is `__version__` in
  `datapy/__init__.py`.
- **One long-lived branch, `master`.** No release branch and no Pages branch.
- **Each deploy target deploys only when its own files change.** A merge that
  changes the package publishes to PyPI; a merge that changes the docs
  redeploys the site; anything else deploys nothing. The path lists are in
  `tools/ci.py` and mirrored in `.github/labeler.yml`: change both together.
- **A pull request that changes the package must raise the version** and add
  a `CHANGELOG.md` section for it; a check on the pull request enforces this.
- **PyPI gets exactly the wheel the checks built and tested**, through
  trusted publishing. No API tokens, and no publishing from a laptop.
- **There is no TestPyPI step.** The name `datapy` on TestPyPI belongs to
  someone else.
- **The site is rendered from the markdown in the repository.** Never write
  content inside `site/`; it holds only the Eleventy config, layout and CSS.
- **The site matches coreydmccarty.dev.** It is styled with Tailwind using
  that site's theme tokens; do not restyle it independently. Pages load the
  main site's `css/theme.css` over a local copy of the tokens in
  `site/styles/site.css`, which is the fallback when that file is
  unavailable. The token names are a contract with the main site's
  repository: never rename, add or remove one on this side alone.
- **The site, the repository and the PyPI page link to each other.** Keep the
  links in `site/eleventy.config.js`, the top of `README.md` and
  `[project.urls]` in `pyproject.toml` pointing at the same three places.

## Maintainer setup and release operations

Not for contributors, and not published: this file is kept out of the site
and the package.

One-time settings, on GitHub and PyPI rather than in the repository:

1. **PyPI**: on the `datapy` project, add a trusted publisher for this
   repository with workflow `main.yml` and environment `pypi`.
2. **GitHub environments**: create `pypi` (add the maintainer as a required
   reviewer, to approve each upload). `github-pages` is created automatically.
3. **GitHub Pages**: set the source to "GitHub Actions".
4. **Branch protection** on `master`: require a pull request, and require the
   one status check "All checks passed". It passes only when every other check
   on the pull request has passed or was not needed (the version check on a
   docs-only change, say), so the list never has to change when a job does.

If a publish or deploy fails part-way, run the **Main** workflow by hand from
the Actions tab: it publishes the current version if PyPI does not have it
yet, and redeploys the site. If only the GitHub release failed after the
upload succeeded, use **Re-run failed jobs** on that run instead: the release
is its own job, so that re-runs it alone with the files that were published.

## Process for every change

1. Work on a feature branch, never on `master`.
2. Format with `black .`.
3. Rebuild the generated docs with `python tools/gendocs.py`.
4. Run `pytest`. It also checks formatting, that the generated docs are
   current, and that the examples in `docs/` still produce the output shown.
5. Add a line to `CHANGELOG.md` for anything a user would notice.
6. If anything under `datapy/`, or `pyproject.toml`, changed, the version must
   go up. Propose patch, minor or major to the maintainer and let them choose;
   see "Versions" in CONTRIBUTING.md.
7. One distinct change per commit, with a message that says why.

### Documentation

- **Everything on the site is public.** `README.md`, `CHANGELOG.md`,
  `CONTRIBUTING.md` and the pages in `docs/` are published; the list is
  `PAGES` in `site/eleventy.config.js`. `docs/cli.md` and
  `docs/python-api.md` are generated from docstrings and flag help, so those
  are public too, and so is the package's own `README.md` on PyPI. Write all
  of it for a user who has never seen this repository: no private paths,
  names or tokens, no internal decisions, and nothing addressed to agents or
  to the maintainer. That belongs in this file. Adding a file to `PAGES`
  publishes it, so read its text first. `CONTRIBUTING.md` is for people who
  change the code: setup, layout, checks and conventions; repository and
  PyPI settings are not.
- A docstring on a public name, and the help text of a flag, are the
  documentation. `docs/python-api.md` and `docs/cli.md` are generated from
  them; never edit those two files by hand.
- Hand-written pages live in `docs/` and are linked from `docs/README.md`.
- State only what was run or measured. Figures in `docs/performance.md` come
  from `tools/benchmark.py`.

### Tests

- Coverage is enforced: `pytest --cov` must stay at or above `fail_under` in
  `pyproject.toml`. Add tests rather than lowering the figure, and check
  that a new test really reaches the code it is named for.
- A behaviour change comes with a test. A new command line form needs both a
  test that it works and a test for the usage error when it is misused.
- A statement shape that affects streaming goes in the lists in
  `tests/test_stream.py`, so both paths are compared.

## Boundaries

- **Do not push, open pull requests, tag, or publish.** The maintainer does
  every remote write and every release. Releases go to PyPI only through
  `.github/workflows/main.yml`.
- **Do not pick a version number yourself.** A package change needs a bump,
  but the maintainer decides which one.
- **This file is not shipped.** `AGENTS.md`, `docs/`, `tools/`, `site/` and
  `.github/` stay out of the built package; `MANIFEST.in` enforces that. Keep it that way
  if the packaging changes.
- **Update this file** when the maintainer makes a new decision of the kind
  listed above, in the same commit as the change that implements it.
