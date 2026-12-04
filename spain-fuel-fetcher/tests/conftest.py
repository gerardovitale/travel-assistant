import pytest
from spain_fuel_api import fetch


@pytest.fixture(autouse=True)
def _reset_last_good_host(monkeypatch):
    """fetch remembers the last host that worked; isolate tests from each other."""
    monkeypatch.setattr(fetch, "_last_good_host", None)
