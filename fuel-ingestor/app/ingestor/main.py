import logging
import time
from dataclasses import dataclass
from dataclasses import field
from datetime import date
from datetime import datetime
from datetime import time as dt_time
from datetime import timedelta
from datetime import timezone

from aggregator.pipeline.runner import append_step_summary
from ingestor import config
from ingestor.spain_fuel_price import list_existing_raw_dates
from ingestor.spain_fuel_price import validate_dataframe
from ingestor.spain_fuel_price import write_spain_fuel_prices_data_as_parquet
from raw_store import RECENT_RAW_LOOKBACK_DAYS
from spain_fuel_api import fetch_fuel_stations
from spain_fuel_api import fetch_historical_fuel_stations
from spain_fuel_api import SourceUnavailableError

LOGGING_FORMAT = "%(name)s - [%(levelname)s] - %(message)s [%(filename)s:%(lineno)d]"
logging.basicConfig(format=LOGGING_FORMAT, level=logging.INFO)
logger = logging.getLogger(__name__)

# Blob time for backfilled days; downstream only keys on the date part of the name.
GAP_FILL_BLOB_TIME = dt_time(11, 0)


@dataclass
class GapFillResult:
    missing: list[date] = field(default_factory=list)
    written: list[date] = field(default_factory=list)
    failed: list[date] = field(default_factory=list)
    error: str | None = None

    @property
    def skipped(self) -> list[date]:
        return [d for d in self.missing if d not in self.written and d not in self.failed]

    @property
    def incomplete(self) -> bool:
        return self.error is not None or len(self.written) < len(self.missing)


def ingest_live_snapshot() -> bool:
    """Fetch the live snapshot and upload it. Returns True on success, False on failure (never raises)."""
    try:
        df = fetch_fuel_stations(base_urls=config.SPAIN_FUEL_API_BASE_URLS, max_age=config.MAX_SNAPSHOT_AGE)
        validate_dataframe(df)
        write_spain_fuel_prices_data_as_parquet(df)
        return True
    except Exception:
        logger.exception("Live snapshot ingestion failed")
        return False


def gap_fill_missing_days(today: date, lookback_days: int = RECENT_RAW_LOOKBACK_DAYS) -> GapFillResult:
    """Backfill raw snapshots for the last *lookback_days* days (excluding today) missing from GCS.

    Uses the historical endpoint (end-of-day snapshot per day). A bad payload for one day is
    logged and the remaining days are still attempted; if the source itself is unreachable the
    remaining days are skipped (retrying them would only burn the job timeout).
    """
    result = GapFillResult()
    start, end = today - timedelta(days=lookback_days), today - timedelta(days=1)
    try:
        existing_days = list_existing_raw_dates(start, end)
    except Exception as exc:
        logger.exception("Gap-fill skipped: could not list existing raw files")
        result.error = f"could not list existing raw files: {exc}"
        return result

    candidate_days = [start + timedelta(days=offset) for offset in range(lookback_days)]
    result.missing = [day for day in candidate_days if day not in existing_days]
    if not result.missing:
        logger.info(f"Gap-fill: no missing days in the last {lookback_days} days")
        return result

    logger.info(f"Gap-fill: missing days {[d.isoformat() for d in result.missing]}")
    for day in result.missing:
        try:
            df = fetch_historical_fuel_stations(
                day, base_urls=config.SPAIN_FUEL_API_BASE_URLS, **config.GAP_FILL_FETCH_KWARGS
            )
            validate_dataframe(df)
            write_spain_fuel_prices_data_as_parquet(df, blob_timestamp=datetime.combine(day, GAP_FILL_BLOB_TIME))
            result.written.append(day)
        except SourceUnavailableError:
            logger.exception(f"Gap-fill: source unreachable for {day.isoformat()}; skipping remaining days")
            result.failed.append(day)
            break
        except Exception:
            logger.exception(f"Gap-fill failed for {day.isoformat()}")
            result.failed.append(day)
    logger.info(f"Gap-fill: wrote {len(result.written)}/{len(result.missing)} missing days")
    return result


def _fmt_days(days: list[date]) -> str:
    return ", ".join(d.isoformat() for d in days) or "—"


def report_run(live_ok: bool, gap_fill: GapFillResult) -> None:
    """Log and surface (job summary) anything that needs attention."""
    warnings = []
    if not live_ok:
        warnings.append("⚠️ Live snapshot failed (see logs). Today's data is missing until the next run.")
    if gap_fill.incomplete:
        warnings.append(
            f"⚠️ Gap-fill incomplete — missing: {_fmt_days(gap_fill.missing)}; written: "
            f"{_fmt_days(gap_fill.written)}; failed: {_fmt_days(gap_fill.failed)}; skipped: "
            f"{_fmt_days(gap_fill.skipped)}" + (f"; error: {gap_fill.error}" if gap_fill.error else "")
        )
    if not warnings:
        return
    for warning in warnings:
        logger.warning(warning)
    append_step_summary("## Fuel ingestor warnings\n\n" + "\n".join(f"- {w}" for w in warnings))


def main():
    logger.info("Starting Spain fuel data ingestion job")
    start_time = time.time()
    today = datetime.now(timezone.utc).date()

    live_ok = ingest_live_snapshot()
    gap_fill = gap_fill_missing_days(today)
    report_run(live_ok, gap_fill)

    if not live_ok and not gap_fill.written:
        raise RuntimeError("Live snapshot failed and gap-fill wrote nothing; no new data ingested")

    elapsed = time.time() - start_time
    status = "successfully" if live_ok and not gap_fill.incomplete else "with warnings"
    logger.info(f"Job finished {status} in {elapsed:.1f} seconds ({elapsed / 60:.1f} minutes)")


if __name__ == "__main__":
    main()
