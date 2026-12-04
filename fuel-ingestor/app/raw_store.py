# Raw snapshot layout in GCS, shared by the ingestor (writer) and the aggregator (reader):
# spain_fuel_prices_<naive UTC ISO timestamp>.parquet — downstream keys on the date in the name.
import re
from datetime import date
from datetime import datetime
from datetime import timedelta
from typing import Any

RAW_BLOB_PREFIX = "spain_fuel_prices_"
RAW_PARQUET_PATTERN = re.compile(rf"{RAW_BLOB_PREFIX}(\d{{4}}-\d{{2}}-\d{{2}})T")
# Window (days before today) the ingestor gap-fills and the aggregator catches up; kept in one place so they match.
RECENT_RAW_LOOKBACK_DAYS = 7


def raw_blob_name(timestamp: datetime) -> str:
    return f"{RAW_BLOB_PREFIX}{timestamp.isoformat(timespec='seconds')}.parquet"


def raw_file_date(blob_name: str) -> date | None:
    match = RAW_PARQUET_PATTERN.search(blob_name)
    return date.fromisoformat(match.group(1)) if match else None


def latest_raw_files_by_day(bucket: Any, start: date, end: date) -> dict[date, str]:
    """Latest raw parquet blob name per day for days in [start, end], oldest day first.

    One ranged listing: names sort chronologically, so the offsets bound the window.
    """
    blobs = bucket.list_blobs(
        prefix=RAW_BLOB_PREFIX,
        start_offset=f"{RAW_BLOB_PREFIX}{start.isoformat()}",
        end_offset=f"{RAW_BLOB_PREFIX}{(end + timedelta(days=1)).isoformat()}",
    )
    latest: dict[date, str] = {}
    for blob in blobs:
        day = raw_file_date(blob.name)
        if day is None or not blob.name.endswith(".parquet") or not start <= day <= end:
            continue
        if blob.name > latest.get(day, ""):
            latest[day] = blob.name
    return dict(sorted(latest.items()))
