> **Lab Academy starter.** This is the tested reference build of Big Data Labs for AI Engineers, Lab 13:
> [Lab 13: ship it](https://claudistack.vercel.app/learn/big-data-labs/lab-13-ship-it). Start your own copy with **Use this template** above, or:
>
> ```bash
> gh repo create my-trip-lake --template HEKNOWSME/lab-academy-trip-lake --public --clone
> ```
>
> Then follow the lesson: run the tests, push, and watch GitHub Actions go green. Make it yours by changing
> one thing the lesson's *Your project* asks for, and keep the tests passing.

# Trip lake

Loads New York City's monthly yellow-taxi trip files into a small Parquet lake that a city analyst can trust:

- **Checked at the door.** Each file must have the columns of the contract, with their types. Every row that breaks a rule (pickup outside the file's month, dropoff before pickup, negative amounts, impossible distances, unknown zones) is kept in `lake/quarantine/` with its reason, never silently dropped.
- **Safe to run again.** Each month is a partition (`lake/trips/month=2024-01/`). Loading a month replaces that partition only, so a re-run or a corrected file never doubles or mixes rows. Loading the exact same file again is skipped. A file whose trips are mostly outside the given month (the wrong `--month`, or the wrong file) is refused and the lake is left as it was.
- **Recorded.** `lake/manifest.json` says which file was loaded for each month, its fingerprint, when, and how many rows were kept and quarantined.

```text
$ python lake.py ingest yellow_tripdata_2024-01.parquet --month 2024-01
2024-01: 2926952 trips kept, 37672 quarantined {'dropoff before pickup': 56, 'impossible distance': 31, 'negative amount': 37567, 'pickup outside the month': 18}
$ python lake.py report
2024-01: 2926952 trips, revenue 80,338,385.14, median fare 12.80, card tip rate 22.5%
2024-02: 2966727 trips, revenue 80,977,927.94, median fare 12.80, card tip rate 22.5%
```

A full month (about 3 million trips, 50 MB) loads in a few seconds on a laptop with DuckDB.

## Run it

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\Activate.ps1
pip install -r requirements.txt
pytest -q                          # 11 passed, 1 skipped (copy yellow_2024-01.csv here for 12)
curl -O https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet
python lake.py ingest yellow_tripdata_2024-01.parquet --month 2024-01
python lake.py report --json report.json
```

Exit code 0 means success; 1 means the file or the month was wrong, with the reason on the error stream:

```text
$ python lake.py ingest yellow_tripdata_2024-02.parquet --month 2024-01
error: yellow_tripdata_2024-02.parquet: 3007515 of 3007526 trips are outside 2024-01; is this the right month? Nothing was changed.
```

Changed a rule in `RULES`? The files have not changed, so a plain re-run skips them: reload each month with `--force`.

## On GitHub

`.github/workflows/lake.yml` runs the tests on every push. **Run workflow** (Actions tab) with a month downloads that month from TLC, loads it, and keeps the lake and the report as a downloadable artifact for 7 days.

## Data and limits

Trip records: [NYC Taxi and Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page), published as open data by the City of New York. The records are as reported by the taxi technology vendors: most negative amounts (72 % in January 2024) are on trips marked as disputed or as no charge, and a quarantined row is not necessarily wrong, only outside what this lake's figures count. Revenue is the sum of `total_amount` for kept trips; tips are recorded for card payments only, so the tip rate uses card trips.
