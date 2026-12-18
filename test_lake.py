import json
from pathlib import Path

import duckdb
import pytest

from lake import CONTRACT, ingest, main, month_bounds, report, write_partition

HEADER = ",".join(CONTRACT)


def trip(pickup="2024-01-10 08:00:00", dropoff="2024-01-10 08:20:00", distance=3.0, pu=161, do=236,
         payment=1, fare=20.0, tip=4.0, total=28.0):
    return f"2,{pickup},{dropoff},1,{distance},{pu},{do},{payment},{fare},{tip},{total}"


def write(tmp_path, rows, name="trips.csv", header=HEADER):
    path = tmp_path / name
    path.write_text("\n".join([header, *rows]) + "\n")
    return path


def test_month_bounds_cross_the_year():
    assert month_bounds("2024-12") == ("timestamp '2024-12-01'", "timestamp '2025-01-01'")


def test_good_rows_are_kept_and_bad_rows_quarantined_with_a_reason(tmp_path):
    path = write(tmp_path, [
        *[trip()] * 100,
        trip(pickup="2002-12-31 22:59:39", dropoff="2002-12-31 23:10:00"),
        trip(pickup="2024-01-31 23:50:00", dropoff="2024-01-31 23:40:00"),
        trip(fare=-20.0, total=-28.0),
        trip(distance=312000.0),
        trip(pu=0),
    ])
    entry = ingest(path, "2024-01", tmp_path / "lake")
    assert entry["kept"] == 100
    assert entry["quarantined"] == {
        "dropoff before pickup": 1, "impossible distance": 1, "negative amount": 1,
        "pickup outside the month": 1, "unknown zone": 1,
    }


def test_loading_twice_gives_the_same_lake(tmp_path):
    path = write(tmp_path, [trip(), trip(fare=10.0, total=15.0)])
    ingest(path, "2024-01", tmp_path / "lake")
    again = ingest(path, "2024-01", tmp_path / "lake", force=True)
    assert again["kept"] == 2
    assert report(tmp_path / "lake")[0]["trips"] == 2


def test_the_same_file_is_skipped_unless_forced(tmp_path):
    path = write(tmp_path, [trip()])
    ingest(path, "2024-01", tmp_path / "lake")
    assert ingest(path, "2024-01", tmp_path / "lake")["skipped"] is True


def test_a_corrected_file_replaces_its_month_only(tmp_path):
    lake = tmp_path / "lake"
    ingest(write(tmp_path, [trip(), trip()], "jan.csv"), "2024-01", lake)
    ingest(write(tmp_path, [trip(pickup="2024-02-03 09:00:00", dropoff="2024-02-03 09:30:00")], "feb.csv"), "2024-02", lake)
    ingest(write(tmp_path, [trip(), trip(), trip()], "jan-v2.csv"), "2024-01", lake)
    assert [(m["month"], m["trips"]) for m in report(lake)] == [("2024-01", 3), ("2024-02", 1)]
    manifest = json.loads((lake / "manifest.json").read_text())
    assert manifest["2024-01"]["source"] == "jan-v2.csv"


def test_a_failed_write_keeps_the_old_partition(tmp_path):
    lake = tmp_path / "lake"
    ingest(write(tmp_path, [trip(), trip()]), "2024-01", lake)
    con = duckdb.connect()
    with pytest.raises(duckdb.Error):
        write_partition(con, "select no_such_column", lake / "trips" / "month=2024-01")
    assert report(lake)[0]["trips"] == 2


def test_a_file_for_another_month_is_refused(tmp_path):
    lake = tmp_path / "lake"
    ingest(write(tmp_path, [trip(), trip()], "jan.csv"), "2024-01", lake)
    february = write(tmp_path, [trip(pickup="2024-02-03 09:00:00", dropoff="2024-02-03 09:30:00")] * 3, "feb.csv")
    with pytest.raises(ValueError, match="3 of 3 trips are outside 2024-01"):
        ingest(february, "2024-01", lake)
    assert report(lake)[0]["trips"] == 2


def test_report_figures(tmp_path):
    ingest(write(tmp_path, [trip(fare=20.0, tip=4.0, total=28.0), trip(payment=2, fare=10.0, tip=0.0, total=14.0)]),
           "2024-01", tmp_path / "lake")
    assert report(tmp_path / "lake") == [{"month": "2024-01", "trips": 2, "revenue": 42.0, "median_fare": 15.0,
                                          "card_tip_rate": 0.2}]


def test_missing_column_is_named(tmp_path):
    path = write(tmp_path, [trip()], header=HEADER.replace("total_amount", "Total_Amount"))
    with pytest.raises(ValueError, match="missing columns: total_amount"):
        ingest(path, "2024-01", tmp_path / "lake")


def test_empty_lake_reports_nothing(tmp_path):
    assert report(tmp_path / "lake") == []


def test_command_line(tmp_path, capsys):
    path = write(tmp_path, [trip()])
    lake = str(tmp_path / "lake")
    assert main(["--lake", lake, "ingest", str(path), "--month", "2024-01"]) == 0
    assert main(["--lake", lake, "report", "--json", str(tmp_path / "r.json")]) == 0
    assert json.loads(Path(tmp_path / "r.json").read_text())[0]["trips"] == 1
    assert main(["--lake", lake, "ingest", str(path), "--month", "January"]) == 1
    assert main(["--lake", lake, "ingest", str(tmp_path / "nope.csv"), "--month", "2024-01"]) == 1
    assert "error:" in capsys.readouterr().err


def test_real_sample(tmp_path):
    sample = Path(__file__).parent / "yellow_2024-01.csv"
    if not sample.exists():
        pytest.skip("copy yellow_2024-01.csv from the course data folder to run this test")
    entry = ingest(sample, "2024-01", tmp_path / "lake")
    assert entry["rows"] == 25018
    assert entry["quarantined"]["pickup outside the month"] == 18
