"""
Measure datapy's time and peak memory on a large generated file, next to awk.

    python tools/benchmark.py              2,000,000 rows
    python tools/benchmark.py 10000000     any other row count

Prints a markdown table. Needs GNU time at /usr/bin/time and awk; the
generated file goes in a temporary directory and is removed afterwards.
Results depend on the machine, so compare the rows with each other rather
than with someone else's numbers.
"""

from __future__ import annotations

import os
import pathlib
import random
import subprocess
import sys
import tempfile

ROOT = pathlib.Path(__file__).resolve().parent.parent
DATAPY = [sys.executable, "-m", "datapy"]
CITIES = ["Atlanta", "Boston", "Chicago", "Denver", "El Paso", "Fresno"]


def generate(path: pathlib.Path, rows: int) -> None:
    random.seed(8)
    with open(path, "w", encoding="utf-8") as out:
        out.write("id,city,amount,note\n")
        for i in range(rows):
            city = random.choice(CITIES)
            out.write(f"{i},{city},{random.randint(0, 1000)},order {i} for {city}\n")


def measure(command: list[str], stdin=None) -> tuple[float, float]:
    """Return (seconds, peak megabytes) for one run of a command."""
    done = subprocess.run(
        ["/usr/bin/time", "-f", "%e %M", *command],
        stdin=stdin,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
        env={**os.environ, "PYTHONPATH": str(ROOT)},
    )
    if done.returncode != 0:
        raise SystemExit(f"{' '.join(command)} failed:\n{done.stderr}")
    seconds, kilobytes = done.stderr.strip().splitlines()[-1].split()
    return float(seconds), int(kilobytes) / 1024


def main(argv: list[str]) -> int:
    rows = int(argv[0]) if argv else 2_000_000
    with tempfile.TemporaryDirectory() as folder:
        data = pathlib.Path(folder) / "orders.csv"
        generate(data, rows)
        size = data.stat().st_size / 1024 / 1024
        file = str(data)
        cases = [
            ("filter rows", "datapy", [*DATAPY, "-sa", file, "-w", "amount > 990"]),
            ("filter rows", "awk", ["awk", "-F,", "NR == 1 || $3 > 990", file]),
            (
                "first 10 matches",
                "datapy",
                [*DATAPY, "-sa", file, "-w", "amount > 990", "-l", "10"],
            ),
            (
                "count per city",
                "datapy",
                [*DATAPY, "-s", "city, count(*)", file, "-g", "city"],
            ),
            (
                "count per city",
                "awk",
                [
                    "awk",
                    "-F,",
                    "NR > 1 { n[$2]++ } END { for (c in n) print c, n[c] }",
                    file,
                ],
            ),
            ("sort by amount", "datapy", [*DATAPY, "-sa", file, "-o", "amount"]),
            ("sort by amount", "sort", ["sort", "-t,", "-k3,3n", file]),
        ]
        print(f"{rows:,} rows, {size:.0f} MB\n")
        print("| Task | Tool | Seconds | Peak memory (MB) |")
        print("|---|---|---|---|")
        for task, tool, command in cases:
            seconds, megabytes = measure(command)
            print(f"| {task} | {tool} | {seconds:.1f} | {megabytes:.0f} |")
        with open(data, encoding="utf-8") as piped:
            seconds, megabytes = measure([*DATAPY, "-sa", "-w", "amount > 990"], piped)
        print(f"| filter rows, piped in | datapy | {seconds:.1f} | {megabytes:.0f} |")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
