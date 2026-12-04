import logging
from collections.abc import Sequence
from datetime import date
from datetime import datetime
from datetime import time
from datetime import timedelta
from datetime import timezone

import pandas as pd
from spain_fuel_api.constants import DATA_SOURCE_TIMEZONE
from spain_fuel_api.fetch import fetch_historical_raw_data
from spain_fuel_api.fetch import fetch_raw_data
from spain_fuel_api.transform import transform_to_dataframe

logger = logging.getLogger(__name__)

# Historical snapshots are stamped at local noon so the UTC timestamp falls on the requested calendar day.
HISTORICAL_SNAPSHOT_LOCAL_TIME = time(12, 0)


def fetch_fuel_stations(
    curl_timeout: int = 120,
    connect_timeout: int = 10,
    max_retries: int = 3,
    retry_base_delay: int = 10,
    exponential_backoff: bool = True,
    base_urls: Sequence[str] | None = None,
    max_age: timedelta | None = None,
) -> pd.DataFrame:
    """Fetch (validated, with host failover) and transform the live snapshot into a DataFrame.

    max_age rejects a snapshot whose Fecha is older than that (fails over to the next host).
    Raises on fetch failure or invalid API response.
    """
    raw_data = fetch_raw_data(
        curl_timeout=curl_timeout,
        connect_timeout=connect_timeout,
        max_retries=max_retries,
        retry_base_delay=retry_base_delay,
        exponential_backoff=exponential_backoff,
        base_urls=base_urls,
        max_age=max_age,
    )
    return transform_to_dataframe(raw_data)


def historical_snapshot_timestamp(day: date) -> str:
    """UTC ISO timestamp used for a historical snapshot of *day* (local noon, Europe/Madrid)."""
    local_dt = DATA_SOURCE_TIMEZONE.localize(datetime.combine(day, HISTORICAL_SNAPSHOT_LOCAL_TIME))
    return local_dt.astimezone(timezone.utc).isoformat()


def fetch_historical_fuel_stations(day: date, **fetch_kwargs) -> pd.DataFrame:
    """Fetch (validated, with host failover) and transform the end-of-day snapshot for *day*.

    Accepts fetch_raw_data's keyword arguments (except path and max_age). The historical
    endpoint reports Fecha as local midnight (e.g. "01/12/2026 0:00:00"), i.e. 23:00 UTC of
    the previous day, so timestamp is overridden with historical_snapshot_timestamp(day) for
    date-based consumers to file the snapshot under *day*.
    """
    raw_data = fetch_historical_raw_data(day, **fetch_kwargs)
    logger.info("Historical snapshot for %s (Fecha=%s)", day, raw_data["Fecha"])
    df = transform_to_dataframe(raw_data)
    df["timestamp"] = historical_snapshot_timestamp(day)
    return df
