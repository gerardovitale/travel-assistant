from datetime import date
from datetime import datetime
from datetime import timedelta
from unittest.mock import Mock
from unittest.mock import patch

import pandas as pd
import pytest
from ingestor.main import append_step_summary
from ingestor.main import gap_fill_missing_days
from ingestor.main import GapFillResult
from ingestor.main import ingest_live_snapshot
from ingestor.main import main
from ingestor.main import report_run
from spain_fuel_api import SourceUnavailableError

TODAY = date(2026, 12, 4)


def _live_df(timestamp: str = "2026-12-04T08:00:00+00:00") -> pd.DataFrame:
    return pd.DataFrame({"timestamp": [timestamp, timestamp]})


@patch("ingestor.main.logger")
@patch("ingestor.main.gap_fill_missing_days", return_value=GapFillResult())
@patch("ingestor.main.ingest_live_snapshot", return_value=True)
def test_main(mock_live, mock_gap_fill, mock_logger):
    main()
    mock_live.assert_called_once()
    mock_gap_fill.assert_called_once()
    assert "successfully" in mock_logger.info.call_args.args[0]


@patch("ingestor.main.append_step_summary")
@patch("ingestor.main.logger")
@patch(
    "ingestor.main.gap_fill_missing_days",
    return_value=GapFillResult(missing=[date(2026, 12, 3)], written=[date(2026, 12, 3)]),
)
@patch("ingestor.main.ingest_live_snapshot", return_value=False)
def test_main_live_failure_with_gap_fill_does_not_raise(mock_live, mock_gap_fill, mock_logger, mock_summary):
    main()
    mock_summary.assert_called_once()
    assert "Live snapshot failed" in mock_summary.call_args.args[0]
    assert "with warnings" in mock_logger.info.call_args.args[0]


@patch("ingestor.main.append_step_summary")
@patch("ingestor.main.logger")
@patch("ingestor.main.gap_fill_missing_days", return_value=GapFillResult())
@patch("ingestor.main.ingest_live_snapshot", return_value=False)
def test_main_raises_when_nothing_ingested(mock_live, mock_gap_fill, mock_logger, mock_summary):
    with pytest.raises(RuntimeError, match="no new data ingested"):
        main()


@patch("ingestor.main.logger")
@patch("ingestor.main.write_spain_fuel_prices_data_as_parquet")
@patch("ingestor.main.validate_dataframe")
@patch("ingestor.main.fetch_fuel_stations")
class TestIngestLiveSnapshot:
    def test_writes_snapshot(self, mock_fetch, mock_validate, mock_write, mock_logger):
        mock_fetch.return_value = _live_df()
        assert ingest_live_snapshot() is True
        mock_write.assert_called_once()

    def test_fetch_failure_returns_false(self, mock_fetch, mock_validate, mock_write, mock_logger):
        mock_fetch.side_effect = ValueError("Stale snapshot")
        assert ingest_live_snapshot() is False
        mock_write.assert_not_called()

    @patch("ingestor.main.config.SPAIN_FUEL_API_BASE_URLS", ["https://cfg.example/P"])
    def test_passes_configured_hosts_and_max_age(self, mock_fetch, mock_validate, mock_write, mock_logger):
        mock_fetch.return_value = _live_df()
        ingest_live_snapshot()
        assert mock_fetch.call_args.kwargs["base_urls"] == ["https://cfg.example/P"]
        assert mock_fetch.call_args.kwargs["max_age"] is not None


@patch("ingestor.main.logger")
@patch("ingestor.main.write_spain_fuel_prices_data_as_parquet")
@patch("ingestor.main.validate_dataframe")
@patch("ingestor.main.fetch_historical_fuel_stations")
@patch("ingestor.main.list_existing_raw_dates")
class TestGapFillMissingDays:
    def test_fetches_only_missing_days(self, mock_existing, mock_hist, mock_validate, mock_write, mock_logger):
        mock_existing.return_value = {date(2026, 11, d) for d in range(27, 31)} | {date(2026, 12, 1)}

        result = gap_fill_missing_days(TODAY, lookback_days=7)

        assert result.missing == [date(2026, 12, 2), date(2026, 12, 3)]
        assert result.written == [date(2026, 12, 2), date(2026, 12, 3)]
        assert not result.incomplete
        assert mock_existing.call_args.args == (date(2026, 11, 27), date(2026, 12, 3))
        assert [c.args[0] for c in mock_hist.call_args_list] == [date(2026, 12, 2), date(2026, 12, 3)]
        assert mock_hist.call_args.kwargs["max_retries"] == 2
        assert [c.kwargs["blob_timestamp"] for c in mock_write.call_args_list] == [
            datetime(2026, 12, 2, 11, 0, 0),
            datetime(2026, 12, 3, 11, 0, 0),
        ]

    def test_no_missing_days_does_nothing(self, mock_existing, mock_hist, mock_validate, mock_write, mock_logger):
        mock_existing.return_value = {date(2026, 11, 27) + timedelta(days=i) for i in range(7)}
        result = gap_fill_missing_days(TODAY)
        assert result.missing == [] and not result.incomplete
        mock_hist.assert_not_called()
        mock_write.assert_not_called()

    def test_bad_payload_for_one_day_does_not_abort(
        self, mock_existing, mock_hist, mock_validate, mock_write, mock_logger
    ):
        mock_existing.return_value = set()
        mock_hist.side_effect = [ValueError("bad payload"), Mock(), Mock()]

        result = gap_fill_missing_days(TODAY, lookback_days=3)

        assert result.written == [date(2026, 12, 2), date(2026, 12, 3)]
        assert result.failed == [date(2026, 12, 1)]
        assert result.incomplete
        assert mock_write.call_count == 2

    def test_source_down_skips_remaining_days(self, mock_existing, mock_hist, mock_validate, mock_write, mock_logger):
        mock_existing.return_value = set()
        mock_hist.side_effect = SourceUnavailableError("all hosts down")

        result = gap_fill_missing_days(TODAY, lookback_days=3)

        assert mock_hist.call_count == 1
        assert result.failed == [date(2026, 12, 1)]
        assert result.skipped == [date(2026, 12, 2), date(2026, 12, 3)]
        assert result.incomplete

    def test_listing_failure_skips_gap_fill(self, mock_existing, mock_hist, mock_validate, mock_write, mock_logger):
        mock_existing.side_effect = RuntimeError("gcs down")
        result = gap_fill_missing_days(TODAY)
        assert result.error is not None and result.incomplete
        mock_hist.assert_not_called()


class TestReportRun:
    @patch("ingestor.main.append_step_summary")
    @patch("ingestor.main.logger")
    def test_silent_when_all_good(self, mock_logger, mock_summary):
        report_run(True, GapFillResult(missing=[date(2026, 12, 3)], written=[date(2026, 12, 3)]))
        mock_summary.assert_not_called()

    @patch("ingestor.main.append_step_summary")
    @patch("ingestor.main.logger")
    def test_warns_on_incomplete_gap_fill_even_when_live_ok(self, mock_logger, mock_summary):
        report_run(True, GapFillResult(missing=[date(2026, 12, 2)], failed=[date(2026, 12, 2)]))
        summary = mock_summary.call_args.args[0]
        assert "Gap-fill incomplete" in summary
        assert "2026-12-02" in summary
        mock_logger.warning.assert_called()


def test_append_step_summary_writes_file(tmp_path, monkeypatch):
    path = tmp_path / "summary.md"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(path))
    append_step_summary("## hi")
    assert path.read_text() == "## hi\n\n"
