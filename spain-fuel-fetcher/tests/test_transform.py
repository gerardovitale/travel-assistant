import json
from datetime import date
from unittest.mock import MagicMock
from unittest.mock import patch

import pandas as pd
import pytest
from spain_fuel_api.client import fetch_fuel_stations
from spain_fuel_api.client import fetch_historical_fuel_stations
from spain_fuel_api.client import historical_snapshot_timestamp
from spain_fuel_api.schema import get_expected_columns
from spain_fuel_api.transform import transform_to_dataframe
from tests.fixture import get_response_raw_data


class TestTransformToDataframe:
    def test_produces_expected_columns(self):
        df = transform_to_dataframe(get_response_raw_data())
        assert list(df.columns) == get_expected_columns()

    def test_drops_unmapped_horario_field(self):
        df = transform_to_dataframe(get_response_raw_data())
        assert "Horario" not in df.columns
        assert "horario" not in df.columns

    def test_float_conversion(self):
        df = transform_to_dataframe(get_response_raw_data(1))
        assert df["diesel_a_price"].iloc[0] == pytest.approx(1.450)
        assert df["latitude"].iloc[0] == pytest.approx(40.4168)

    def test_string_lowercase_and_strip(self):
        raw = get_response_raw_data(1)
        raw["ListaEESSPrecio"][0]["Provincia"] = "  MADRID  "
        df = transform_to_dataframe(raw)
        assert df["province"].iloc[0] == "madrid"

    def test_timestamp_is_utc_iso(self):
        df = transform_to_dataframe(get_response_raw_data(1))
        ts = df["timestamp"].iloc[0]
        assert "+00:00" in ts or ts.endswith("Z")

    def test_empty_price_becomes_nan(self):
        df = transform_to_dataframe(get_response_raw_data(1))
        assert pd.isna(df["biodiesel_price"].iloc[0])


class TestFetchFuelStations:
    @patch("spain_fuel_api.fetch.subprocess.run")
    def test_end_to_end_returns_dataframe(self, mock_run):
        raw = get_response_raw_data(3)
        mock_run.return_value = MagicMock(stdout=json.dumps(raw))
        df = fetch_fuel_stations(curl_timeout=10)
        assert list(df.columns) == get_expected_columns()
        assert len(df) == 3

    @patch("spain_fuel_api.fetch.time.sleep")
    @patch("spain_fuel_api.fetch.subprocess.run")
    def test_bad_api_status_raises(self, mock_run, mock_sleep):
        raw = get_response_raw_data()
        raw["ResultadoConsulta"] = "ERROR"
        mock_run.return_value = MagicMock(stdout=json.dumps(raw))
        with pytest.raises(ValueError, match="non-OK status"):
            fetch_fuel_stations(curl_timeout=10)


class TestFetchHistoricalFuelStations:
    @patch("spain_fuel_api.fetch.subprocess.run")
    def test_timestamp_lands_on_requested_day(self, mock_run):
        # Historical endpoint reports local midnight, which is 23:00 UTC of the previous day.
        raw = get_response_raw_data(2)
        raw["Fecha"] = "02/12/2026 0:00:00"
        mock_run.return_value = MagicMock(stdout=json.dumps(raw))
        df = fetch_historical_fuel_stations(date(2026, 12, 2), curl_timeout=10)
        assert list(df.columns) == get_expected_columns()
        assert len(df) == 2
        assert df["timestamp"].unique().tolist() == ["2026-12-02T11:00:00+00:00"]
        assert pd.to_datetime(df["timestamp"].iloc[0]).date() == date(2026, 12, 2)

    def test_snapshot_timestamp_handles_summer_time(self):
        assert historical_snapshot_timestamp(date(2026, 7, 15)) == "2026-07-15T10:00:00+00:00"

    @patch("spain_fuel_api.fetch.time.sleep")
    @patch("spain_fuel_api.fetch.subprocess.run")
    def test_bad_api_status_raises(self, mock_run, mock_sleep):
        raw = get_response_raw_data()
        raw["ResultadoConsulta"] = "ERROR"
        mock_run.return_value = MagicMock(stdout=json.dumps(raw))
        with pytest.raises(ValueError, match="non-OK status"):
            fetch_historical_fuel_stations(date(2026, 12, 2), curl_timeout=10)
