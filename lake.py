"""Trip lake: load monthly NYC taxi trip files into a small Parquet lake, safely and repeatably.

    python lake.py ingest yellow_tripdata_2024-01.parquet --month 2024-01
    python lake.py report --json report.json

Each month's file is checked against a contract, every row that breaks a rule is kept aside in
quarantine with its reason, and the good rows replace that month's partition: loading the same
file twice gives the same lake. A manifest records what was loaded, when, and how many rows.
"""
import argparse
import hashlib
import json
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

import duckdb

# ---------- contract
CONTRACT = {
    "VendorID": "INTEGER",
    "tpep_pickup_datetime": "TIMESTAMP",
    "tpep_dropoff_datetime": "TIMESTAMP",
    "passenger_count": "BIGINT",
    "trip_distance": "DOUBLE",
    "PULocationID": "INTEGER",
    "DOLocationID": "INTEGER",
    "payment_type": "BIGINT",
    "fare_amount": "DOUBLE",
    "tip_amount": "DOUBLE",
    "total_amount": "DOUBLE",
}


def read_source(con, path):
    """A relation over a CSV or Parquet trip file, with every contract column cast to its type."""
    path = Path(path).as_posix()
    reader = f"read_parquet('{path}')" if path.endswith(".parquet") else f"read_csv('{path}', header=true)"
    found = [row[0] for row in con.sql(f"describe select * from {reader}").fetchall()]
    missing = [c for c in CONTRACT if c not in found]
    if missing:
        raise ValueError(f"{Path(path).name} is missing columns: {', '.join(missing)}")
    columns = ", ".join(f'cast("{c}" as {t}) as "{c}"' for c, t in CONTRACT.items())
    return con.sql(f"select {columns} from {reader}")


# ---------- rules
RULES = {
    "pickup outside the month": "tpep_pickup_datetime < {start} or tpep_pickup_datetime >= {end}",
    "dropoff before pickup": "tpep_dropoff_datetime < tpep_pickup_datetime",
    "negative amount": "fare_amount < 0 or total_amount < 0",
    "impossible distance": "trip_distance < 0 or trip_distance > 200",
    "unknown zone": "PULocationID not between 1 and 265 or DOLocationID not between 1 and 265",
}
# A month's own file has a few trips outside it (18 of 2,964,624 in January 2024). If more than this
# share is outside, the file is almost certainly another month's: refuse it rather than replace the month.
MAX_OUTSIDE = 0.01


def month_bounds(month):
    """'2024-01' -> SQL literals for the first instant of the month and of the next one."""
    start = datetime.strptime(month, "%Y-%m")
    end = start.replace(year=start.year + start.month // 12, month=start.month % 12 + 1)
    return f"timestamp '{start:%Y-%m-%d}'", f"timestamp '{end:%Y-%m-%d}'"


def problem_sql(month):
    """A SQL expression giving the first broken rule's name for a row, or NULL when the row is fine."""
    start, end = month_bounds(month)
    cases = " ".join(f"when {rule.format(start=start, end=end)} then '{name}'" for name, rule in RULES.items())
    return f"case {cases} end"


# ---------- ingest
def file_hash(path):
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()[:16]


def write_partition(con, query, folder):
    """Replace one partition folder with the rows of `query`, written as a single Parquet file.

    The new file is written in lake/_staging first and swapped in only when complete, so a failure
    while writing leaves the old partition as it was, never empty or half-written.
    """
    folder = Path(folder)
    work = folder.parent.parent / "_staging" / folder.parent.name
    new, old = work / f"{folder.name}.new", work / f"{folder.name}.old"
    for leftover in (new, old):
        if leftover.exists():
            shutil.rmtree(leftover)
    new.mkdir(parents=True)
    con.sql(f"copy ({query}) to '{(new / 'part-0.parquet').as_posix()}' (format parquet)")
    folder.parent.mkdir(parents=True, exist_ok=True)
    if folder.exists():
        folder.rename(old)
    new.rename(folder)
    if old.exists():
        shutil.rmtree(old)


def ingest(path, month, lake="lake", force=False):
    """Load one month's file into the lake. Returns the manifest entry for this month."""
    lake = Path(lake)
    manifest_path = lake / "manifest.json"
    manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else {}
    digest = file_hash(path)
    if not force and manifest.get(month, {}).get("sha256") == digest:
        return {**manifest[month], "skipped": True}
    con = duckdb.connect()
    # Read and check the file once; both partitions and the counts come from this table.
    read_source(con, path).select(f"*, {problem_sql(month)} as problem").create("checked")
    counts = dict(con.sql("select coalesce(problem, 'ok'), count(*) from checked group by 1").fetchall())
    outside, rows = counts.get("pickup outside the month", 0), sum(counts.values())
    if outside > MAX_OUTSIDE * rows:
        raise ValueError(f"{Path(path).name}: {outside} of {rows} trips are outside {month}; "
                         f"is this the right month? Nothing was changed.")
    write_partition(con, "select * exclude (problem) from checked where problem is null",
                    lake / "trips" / f"month={month}")
    write_partition(con, "select * from checked where problem is not null",
                    lake / "quarantine" / f"month={month}")
    entry = {
        "source": Path(path).name,
        "sha256": digest,
        "loaded_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "rows": sum(counts.values()),
        "kept": counts.pop("ok", 0),
        "quarantined": dict(sorted(counts.items())),
    }
    manifest[month] = entry
    manifest_path.write_text(json.dumps(dict(sorted(manifest.items())), indent=2))
    return entry


# ---------- report
def report(lake="lake"):
    """Per month: trips, revenue, median fare and tip rate on card payments, from the lake only."""
    if not any(Path(lake).glob("trips/*/*.parquet")):
        return []
    trips = (Path(lake) / "trips" / "*" / "*.parquet").as_posix()
    con = duckdb.connect()
    rows = con.sql(f"""
        select month,
               count(*) as trips,
               round(sum(total_amount), 2) as revenue,
               round(median(fare_amount), 2) as median_fare,
               round(sum(tip_amount) filter (where payment_type = 1)
                     / sum(fare_amount) filter (where payment_type = 1), 4) as card_tip_rate
        from read_parquet('{trips}', hive_partitioning = true)
        group by month order by month""").fetchall()
    names = ["month", "trips", "revenue", "median_fare", "card_tip_rate"]
    return [dict(zip(names, row)) for row in rows]


# ---------- cli
def main(argv=None):
    parser = argparse.ArgumentParser(prog="lake", description="Load monthly taxi trip files into a Parquet lake.")
    parser.add_argument("--lake", default="lake", help="lake folder (default: lake)")
    commands = parser.add_subparsers(dest="command", required=True)
    load = commands.add_parser("ingest", help="check one month's file and replace that month in the lake")
    load.add_argument("file", help="a TLC yellow trip file, .parquet or .csv")
    load.add_argument("--month", required=True, help="the file's month, YYYY-MM")
    load.add_argument("--force", action="store_true", help="load again even if this exact file was loaded")
    show = commands.add_parser("report", help="monthly figures from the lake")
    show.add_argument("--json", help="also write the report to this file")
    args = parser.parse_args(argv)
    try:
        if args.command == "ingest":
            try:
                datetime.strptime(args.month, "%Y-%m")
            except ValueError:
                raise ValueError(f"--month must look like 2024-01, not {args.month!r}") from None
            entry = ingest(args.file, args.month, args.lake, args.force)
            if entry.get("skipped"):
                print(f"{args.month}: this file is already loaded ({entry['kept']} trips); use --force to reload")
            else:
                print(f"{args.month}: {entry['kept']} trips kept, "
                      f"{entry['rows'] - entry['kept']} quarantined {entry['quarantined']}")
        else:
            months = report(args.lake)
            for m in months:
                print(f"{m['month']}: {m['trips']} trips, revenue {m['revenue']:,.2f}, "
                      f"median fare {m['median_fare']:.2f}, card tip rate {m['card_tip_rate']:.1%}")
            if args.json:
                Path(args.json).write_text(json.dumps(months, indent=2))
    except FileNotFoundError as error:
        print(f"error: file not found: {error.filename or error}", file=sys.stderr)
        return 1
    except (ValueError, duckdb.Error) as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    return 0


# ---------- run
if __name__ == "__main__":
    sys.exit(main())
