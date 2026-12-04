import json
import logging
import subprocess
import time
from collections.abc import Sequence
from datetime import date
from datetime import timedelta

from spain_fuel_api.constants import DATA_SOURCE_BASE_URLS
from spain_fuel_api.constants import HISTORICAL_DATE_FORMAT
from spain_fuel_api.constants import HISTORICAL_PATH
from spain_fuel_api.constants import STATIONS_PATH
from spain_fuel_api.constants import USER_AGENT
from spain_fuel_api.validate import validate_api_response

logger = logging.getLogger(__name__)

TRANSPORT_ERRORS = (subprocess.CalledProcessError, subprocess.TimeoutExpired)

# Host that last returned a valid payload; tried first next time so a dead primary doesn't cost a full
# retry budget on every call (long-lived dashboard loop, ingestor live fetch followed by gap-fill).
_last_good_host: str | None = None


class SourceUnavailableError(RuntimeError):
    """Every data source host failed at the transport level (curl error or timeout)."""


def _resolve_base_urls(base_urls: Sequence[str] | None) -> tuple[str, ...]:
    """Use caller-supplied hosts (from service config) when given, else DATA_SOURCE_BASE_URLS.

    Only https:// hosts are accepted (curl runs as a subprocess; sftp/scp/file schemes are
    dropped). If no supplied host survives, the built-in list is used.
    """
    valid = []
    for raw in base_urls or ():
        url = raw.strip().rstrip("/")
        if not url:
            continue
        if not url.startswith("https://"):
            logger.warning("Ignoring non-https data source host: %r", url)
            continue
        valid.append(url)
    return tuple(valid) or DATA_SOURCE_BASE_URLS


def _prefer_last_good(hosts: tuple[str, ...]) -> tuple[str, ...]:
    if _last_good_host in hosts:
        return (_last_good_host, *(h for h in hosts if h != _last_good_host))
    return hosts


def _curl_json(url: str, curl_timeout: int, connect_timeout: int) -> dict:
    result = subprocess.run(
        [
            "curl",
            "-s",
            "-f",
            "-L",
            "--connect-timeout",
            str(connect_timeout),
            "--max-time",
            str(curl_timeout),
            "--tlsv1.2",
            "--tls-max",
            "1.2",
            "-H",
            "Accept: application/json",
            "-A",
            USER_AGENT,
            url,
        ],
        capture_output=True,
        text=True,
        check=True,
        timeout=curl_timeout + connect_timeout,
    )
    return json.loads(result.stdout)


def _fetch_with_retries(
    url: str,
    curl_timeout: int,
    connect_timeout: int,
    max_retries: int,
    retry_base_delay: int,
    exponential_backoff: bool,
    max_age: timedelta | None,
) -> dict:
    """Fetch and validate one URL. Transport errors are retried with backoff; a bad payload (non-JSON,
    rejected by validate_api_response, stale) raises ValueError at once — re-downloading it won't help."""
    for attempt in range(1, max_retries + 1):
        try:
            data = _curl_json(url, curl_timeout, connect_timeout)
        except TRANSPORT_ERRORS as exc:
            if attempt == max_retries:
                logger.error("All %d fetch attempts failed for %s: %s", max_retries, url, exc)
                raise
            delay = retry_base_delay * (2 ** (attempt - 1)) if exponential_backoff else retry_base_delay
            logger.warning("Fetch attempt %d/%d failed: %s. Retrying in %ds...", attempt, max_retries, exc, delay)
            time.sleep(delay)
            continue
        validate_api_response(data, max_age=max_age)
        return data
    raise RuntimeError("max_retries must be >= 1")


def fetch_raw_data(
    curl_timeout: int = 120,
    connect_timeout: int = 10,
    max_retries: int = 3,
    retry_base_delay: int = 10,
    exponential_backoff: bool = True,
    path: str = STATIONS_PATH,
    base_urls: Sequence[str] | None = None,
    max_age: timedelta | None = None,
) -> dict:
    """Fetch and validate raw fuel-price JSON from the Spain government API using curl.

    Python's ssl module (OpenSSL 3.x) is blocked by the server's TLS fingerprinting,
    while curl's TLS handshake is accepted. We use subprocess + curl to bypass this.

    Hosts come from base_urls (default: DATA_SOURCE_BASE_URLS), last-good host first. On each
    host, curl errors/timeouts are retried (with exponential_backoff the delay is
    retry_base_delay * 2**(attempt-1), else a fixed retry_base_delay); a bad payload (non-JSON,
    rejected by validate_api_response, or older than max_age) fails over immediately.
    Once every host has failed: raises the last ValueError if any host returned a bad payload,
    else SourceUnavailableError.
    """
    global _last_good_host
    hosts = _prefer_last_good(_resolve_base_urls(base_urls))
    payload_error: ValueError | None = None
    for index, base_url in enumerate(hosts, start=1):
        url = f"{base_url}/{path}"
        logger.info("Fetching fuel price raw data from %s (host %d/%d)", url, index, len(hosts))
        try:
            data = _fetch_with_retries(
                url, curl_timeout, connect_timeout, max_retries, retry_base_delay, exponential_backoff, max_age
            )
        except ValueError as exc:
            logger.warning("Host %s returned an invalid payload: %s", base_url, exc)
            payload_error = exc
            continue
        except TRANSPORT_ERRORS:
            logger.warning("Host %s unavailable", base_url)
            continue
        _last_good_host = base_url
        logger.info("Fetched fuel price raw data from %s", base_url)
        return data
    logger.error("All %d data source hosts failed", len(hosts))
    if payload_error is not None:
        raise payload_error
    raise SourceUnavailableError(f"All {len(hosts)} data source hosts unreachable for {path}")


def fetch_historical_raw_data(day: date, **kwargs) -> dict:
    """Fetch the raw end-of-day snapshot for *day* from the historical endpoint.

    Accepts the same keyword arguments as fetch_raw_data (except path and max_age).
    """
    return fetch_raw_data(path=HISTORICAL_PATH.format(date=day.strftime(HISTORICAL_DATE_FORMAT)), **kwargs)
