from datetime import date
from datetime import datetime
from unittest.mock import MagicMock

from raw_store import latest_raw_files_by_day
from raw_store import raw_blob_name
from raw_store import raw_file_date


def _blob(name):
    blob = MagicMock()
    blob.name = name
    return blob


def test_raw_blob_name_round_trips_date():
    name = raw_blob_name(datetime(2026, 12, 2, 11, 0, 0))
    assert name == "spain_fuel_prices_2026-12-02T11:00:00.parquet"
    assert raw_file_date(name) == date(2026, 12, 2)


def test_latest_raw_files_by_day_uses_one_ranged_listing():
    bucket = MagicMock()
    bucket.list_blobs.return_value = [
        _blob("spain_fuel_prices_2026-12-01T05:00:00.parquet"),
        _blob("spain_fuel_prices_2026-12-01T23:21:10.parquet"),
        _blob("spain_fuel_prices_2026-12-03T11:00:00.parquet"),
        _blob("spain_fuel_prices_2026-12-03T11:00:00.csv"),
        _blob("spain_fuel_prices_2026-12-09T05:00:00.parquet"),  # outside window
    ]

    result = latest_raw_files_by_day(bucket, date(2026, 12, 1), date(2026, 12, 3))

    assert result == {
        date(2026, 12, 1): "spain_fuel_prices_2026-12-01T23:21:10.parquet",
        date(2026, 12, 3): "spain_fuel_prices_2026-12-03T11:00:00.parquet",
    }
    bucket.list_blobs.assert_called_once_with(
        prefix="spain_fuel_prices_",
        start_offset="spain_fuel_prices_2026-12-01",
        end_offset="spain_fuel_prices_2026-12-04",
    )
