import json
import subprocess
from datetime import date
from datetime import datetime
from datetime import timedelta
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
from spain_fuel_api.constants import DATA_SOURCE_BASE_URLS
from spain_fuel_api.fetch import fetch_historical_raw_data
from spain_fuel_api.fetch import fetch_raw_data
from spain_fuel_api.fetch import SourceUnavailableError
from tests.fixture import get_response_raw_data

SINGLE_HOST = ("https://host-a.example/PreciosCarburantes",)


class TestCurlAvailability:
    def test_curl_is_available(self):
        """curl binary required for API data extraction."""
        result = subprocess.run(["curl", "--version"], capture_output=True, text=True)
        assert result.returncode == 0


class TestFetchRawData:
    @patch("spain_fuel_api.fetch.subprocess.run")
    def test_returns_parsed_json(self, mock_run):
        expected = get_response_raw_data()
        mock_run.return_value = MagicMock(stdout=json.dumps(expected))
        result = fetch_raw_data(base_urls=SINGLE_HOST)
        mock_run.assert_called_once()
        assert result == expected

    @patch("spain_fuel_api.fetch.time.sleep")
    @patch("spain_fuel_api.fetch.subprocess.run")
    def test_retries_on_error_then_succeeds(self, mock_run, mock_sleep):
        expected = get_response_raw_data()
        mock_run.side_effect = [
            subprocess.CalledProcessError(22, "curl"),
            MagicMock(stdout=json.dumps(expected)),
        ]
        result = fetch_raw_data(base_urls=SINGLE_HOST)
        assert mock_run.call_count == 2
        mock_sleep.assert_called_once_with(10)
        assert result == expected

    @patch("spain_fuel_api.fetch.time.sleep")
    @patch("spain_fuel_api.fetch.subprocess.run")
    def test_exponential_backoff_delays(self, mock_run, mock_sleep):
        mock_run.side_effect = subprocess.CalledProcessError(22, "curl")
        with pytest.raises(SourceUnavailableError):
            fetch_raw_data(max_retries=3, retry_base_delay=10, base_urls=SINGLE_HOST)
        assert [c.args[0] for c in mock_sleep.call_args_list] == [10, 20]

    @patch("spain_fuel_api.fetch.time.sleep")
    @patch("spain_fuel_api.fetch.subprocess.run")
    def test_fixed_backoff_delays(self, mock_run, mock_sleep):
        mock_run.side_effect = subprocess.CalledProcessError(22, "curl")
        with pytest.raises(SourceUnavailableError):
            fetch_raw_data(max_retries=3, retry_base_delay=10, exponential_backoff=False, base_urls=SINGLE_HOST)
        assert [c.args[0] for c in mock_sleep.call_args_list] == [10, 10]

    @patch("spain_fuel_api.fetch.time.sleep")
    @patch("spain_fuel_api.fetch.subprocess.run")
    def test_raises_after_all_retries_exhausted(self, mock_run, mock_sleep):
        mock_run.side_effect = subprocess.CalledProcessError(22, "curl")
        with pytest.raises(SourceUnavailableError):
            fetch_raw_data(base_urls=SINGLE_HOST)
        assert mock_run.call_count == 3
        assert mock_sleep.call_count == 2

    @patch("spain_fuel_api.fetch.time.sleep")
    @patch("spain_fuel_api.fetch.subprocess.run")
    def test_raises_on_timeout_exhausted(self, mock_run, mock_sleep):
        mock_run.side_effect = subprocess.TimeoutExpired("curl", 10)
        with pytest.raises(SourceUnavailableError):
            fetch_raw_data(base_urls=SINGLE_HOST)
        assert mock_run.call_count == 3


def _called_url(call) -> str:
    return call.args[0][-1]


class TestHostFailover:
    @patch("spain_fuel_api.fetch.time.sleep")
    @patch("spain_fuel_api.fetch.subprocess.run")
    def test_fails_over_to_next_host_after_retries_exhausted(self, mock_run, mock_sleep):
        expected = get_response_raw_data()
        mock_run.side_effect = [
            subprocess.CalledProcessError(22, "curl"),
            subprocess.CalledProcessError(22, "curl"),
            MagicMock(stdout=json.dumps(expected)),
        ]
        result = fetch_raw_data(max_retries=2, base_urls=("https://a.example/P", "https://b.example/P"))
        assert result == expected
        urls = [_called_url(c) for c in mock_run.call_args_list]
        assert urls == [
            "https://a.example/P/EstacionesTerrestres/",
            "https://a.example/P/EstacionesTerrestres/",
            "https://b.example/P/EstacionesTerrestres/",
        ]

    @patch("spain_fuel_api.fetch.time.sleep")
    @patch("spain_fuel_api.fetch.subprocess.run")
    def test_raises_when_all_hosts_fail(self, mock_run, mock_sleep):
        mock_run.side_effect = subprocess.CalledProcessError(22, "curl")
        with pytest.raises(SourceUnavailableError):
            fetch_raw_data(max_retries=2, base_urls=("https://a.example/P", "https://b.example/P"))
        assert mock_run.call_count == 4

    @patch("spain_fuel_api.fetch.subprocess.run")
    def test_default_hosts_try_mirror_first(self, mock_run):
        mock_run.return_value = MagicMock(stdout=json.dumps(get_response_raw_data()))
        fetch_raw_data()
        assert _called_url(mock_run.call_args) == f"{DATA_SOURCE_BASE_URLS[0]}/EstacionesTerrestres/"
        assert "energia.serviciosmin.gob.es" in DATA_SOURCE_BASE_URLS[0]

    @patch("spain_fuel_api.fetch.time.sleep")
    @patch("spain_fuel_api.fetch.subprocess.run")
    def test_non_json_body_fails_over(self, mock_run, mock_sleep):
        expected = get_response_raw_data()
        mock_run.side_effect = [
            MagicMock(stdout="<html>Mantenimiento</html>"),
            MagicMock(stdout=json.dumps(expected)),
        ]
        result = fetch_raw_data(max_retries=1, base_urls=("https://a.example/P", "https://b.example/P"))
        assert result == expected
        assert _called_url(mock_run.call_args) == "https://b.example/P/EstacionesTerrestres/"

    @patch("spain_fuel_api.fetch.time.sleep")
    @patch("spain_fuel_api.fetch.subprocess.run")
    def test_non_ok_payload_fails_over_without_retry(self, mock_run, mock_sleep):
        bad = get_response_raw_data()
        bad["ResultadoConsulta"] = "ERROR"
        good = get_response_raw_data()
        mock_run.side_effect = [MagicMock(stdout=json.dumps(bad)), MagicMock(stdout=json.dumps(good))]
        result = fetch_raw_data(max_retries=3, base_urls=("https://a.example/P", "https://b.example/P"))
        assert result == good
        assert mock_run.call_count == 2
        mock_sleep.assert_not_called()

    @patch("spain_fuel_api.fetch.subprocess.run")
    def test_stale_snapshot_fails_over(self, mock_run):
        stale = get_response_raw_data()
        stale["Fecha"] = "01/01/2020 10:00:00"
        fresh = get_response_raw_data()
        fresh["Fecha"] = datetime.now().strftime("%d/%m/%Y %H:%M:%S")
        mock_run.side_effect = [MagicMock(stdout=json.dumps(stale)), MagicMock(stdout=json.dumps(fresh))]
        result = fetch_raw_data(max_age=timedelta(days=1), base_urls=("https://a.example/P", "https://b.example/P"))
        assert result == fresh

    @patch("spain_fuel_api.fetch.subprocess.run")
    def test_last_good_host_is_tried_first(self, mock_run):
        hosts = ("https://a.example/P", "https://b.example/P")
        good = MagicMock(stdout=json.dumps(get_response_raw_data()))
        mock_run.side_effect = [subprocess.CalledProcessError(22, "curl"), good, good]
        fetch_raw_data(max_retries=1, base_urls=hosts)
        fetch_raw_data(max_retries=1, base_urls=hosts)
        urls = [_called_url(c) for c in mock_run.call_args_list]
        assert urls[-1] == "https://b.example/P/EstacionesTerrestres/"
        assert mock_run.call_count == 3

    @patch("spain_fuel_api.fetch.time.sleep")
    @patch("spain_fuel_api.fetch.subprocess.run")
    def test_empty_station_list_raises_when_all_hosts_fail(self, mock_run, mock_sleep):
        bad = get_response_raw_data()
        bad["ListaEESSPrecio"] = []
        mock_run.return_value = MagicMock(stdout=json.dumps(bad))
        with pytest.raises(ValueError, match="ListaEESSPrecio"):
            fetch_raw_data(max_retries=1, base_urls=("https://a.example/P", "https://b.example/P"))
        assert mock_run.call_count == 2


class TestBaseUrlResolution:
    @patch("spain_fuel_api.fetch.subprocess.run")
    def test_configured_hosts_are_normalized(self, mock_run):
        mock_run.return_value = MagicMock(stdout=json.dumps(get_response_raw_data()))
        fetch_raw_data(base_urls=[" https://cfg.example/P/ ", ""])
        assert _called_url(mock_run.call_args) == "https://cfg.example/P/EstacionesTerrestres/"

    @patch("spain_fuel_api.fetch.subprocess.run")
    def test_non_https_hosts_are_ignored(self, mock_run):
        mock_run.return_value = MagicMock(stdout=json.dumps(get_response_raw_data()))
        fetch_raw_data(base_urls=["file:///etc/passwd", "sftp://evil.example/x"])
        assert _called_url(mock_run.call_args) == f"{DATA_SOURCE_BASE_URLS[0]}/EstacionesTerrestres/"


class TestFetchHistoricalRawData:
    @patch("spain_fuel_api.fetch.subprocess.run")
    def test_builds_historical_url_with_spanish_date_format(self, mock_run):
        mock_run.return_value = MagicMock(stdout=json.dumps(get_response_raw_data()))
        fetch_historical_raw_data(date(2026, 12, 2), base_urls=SINGLE_HOST)
        assert _called_url(mock_run.call_args) == f"{SINGLE_HOST[0]}/EstacionesTerrestresHist/02-12-2026"
