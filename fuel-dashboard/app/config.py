from typing import Any

from pydantic import Field
from pydantic.fields import FieldInfo
from pydantic_settings import BaseSettings
from pydantic_settings import EnvSettingsSource
from pydantic_settings import PydanticBaseSettingsSource
from pydantic_settings import SettingsConfigDict

# Fields where a plain comma-separated env var is accepted instead of JSON.
# Add the Python field name here whenever a new list[str] field needs CSV support.
_CSV_LIST_FIELDS = {"report_brands", "realtime_api_base_urls"}


class _CsvListEnvSource(EnvSettingsSource):
    """Custom env source that accepts CSV strings for designated list[str] fields.

    pydantic-settings normally requires JSON arrays for list fields. This source
    intercepts CSV values (anything that doesn't look like a JSON array) before the
    JSON decoder sees them, so DASHBOARD_REPORT_BRANDS=ballenoil,repsol,costco works
    without wrapping in brackets. JSON format still works too.
    """

    def prepare_field_value(self, field_name: str, field: FieldInfo, value: Any, value_is_complex: bool) -> Any:
        if field_name in _CSV_LIST_FIELDS and isinstance(value, str):
            stripped = value.strip()
            if not stripped.startswith(("[", "{")):
                return [s.strip() for s in stripped.split(",") if s.strip()]
        return super().prepare_field_value(field_name, field, value, value_is_complex)


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="DASHBOARD_")

    gcp_project_id: str = "travel-assistant-417315"
    gcs_bucket_name: str = "travel-assistant-spain-fuel-prices"

    cache_ttl_seconds: int = 86400
    parquet_cache_dir: str = "/tmp/parquet_cache"
    parquet_cache_max_age_hours: int = 2

    duckdb_threads: int = 2
    duckdb_memory_limit: str = "1GB"

    port: int = 8080
    host: str = "0.0.0.0"

    geocoding_user_agent: str = "spain-fuel-dashboard"

    default_radius_km: float = 5.0
    default_limit: int = 5

    default_consumption_lper100km: float = 7.0
    default_tank_liters: float = 40.0
    default_fills_per_month: int = 2  # assumption for the reportes savings estimate
    default_refill_liters: float = 30.0
    default_fuel_level_pct: float = 25.0
    default_max_detour_minutes: float = 5.0
    default_min_fuel_at_destination_pct: float = 40.0

    osrm_base_url: str = "https://router.project-osrm.org"
    osrm_timeout: float = 5.0
    osrm_enabled: bool = True
    # Extra OSRM routes planned for one-way trips; 0 disables.
    # OSRM rejects more than its --max-alternatives (default 3).
    trip_max_route_alternatives: int = Field(default=2, ge=0, le=3)

    rate_limit: str = "60/minute"

    # MCP layer (see app/mcp_layer/). Off by default in effect: mcp_enabled=True but the server
    # refuses to mount without a configured shared secret, so a fresh deploy stays closed.
    mcp_enabled: bool = True
    mcp_api_key: str | None = None
    mcp_rate_limit: str = "30/minute"

    realtime_enabled: bool = True
    realtime_refresh_seconds: int = 600
    realtime_curl_timeout: int = 120
    realtime_connect_timeout: int = 10
    realtime_max_retries: int = 3
    realtime_retry_base_delay: int = 10
    # Gov API hosts tried in order (https only); empty = spain_fuel_api.DATA_SOURCE_BASE_URLS. CSV accepted.
    realtime_api_base_urls: list[str] = []

    ui_test_mode: bool = False
    ui_fixture_set: str = "happy_path"
    disable_external_assets: bool = False
    # Dev-only component gallery at /styleguide (always on in ui_test_mode). 404 when off.
    styleguide_enabled: bool = False

    insights_zones_enabled: bool = False
    insights_historical_enabled: bool = False
    insights_reportes_enabled: bool = True

    # The fuel-type report: the "combustible" report inside the Reportes tab, its /reportes/fuel-type/*
    # endpoints and the "Gasolina o diésel" calculator on /insights, which reads them. On: the catalog's
    # WLTP figures come from IDAE (see app/data/vehicle_catalog.json).
    report_fuel_type_enabled: bool = True
    # Default annual mileage for the report and the calculator (snapped to the calculator's 1000 km
    # slider steps). In the Reportes tab it only scales the euro gap, as fuel-only cost is linear in km;
    # in the calculator it can flip the winner, because the diesel's purchase premium is netted off.
    report_fuel_type_default_km_year: int = 15000
    report_fuel_type_default_pair: str = "vw-golf"

    # Default Tendencias tab filters. Province is the raw DB key (e.g. "madrid"); empty means "Todas".
    # Period must be one of week/month/quarter/half_year/year.
    trends_default_province: str = "madrid"
    trends_default_period: str = "half_year"

    # Brent-crude overlay + fuel/Brent correlation KPI inside the Tendencias tab (see
    # app/services/commodity_service.py).
    commodities_enabled: bool = True
    commodities_default_window_days: int = 90
    # Default brand pre-selection for the reportes picker (the user can pick up to 4 of any brand).
    # Override: DASHBOARD_REPORT_BRANDS=cepsa,repsol,ballenoil,costco  (empty = all brands)
    report_brands: list[str] = ["cepsa", "repsol", "ballenoil", "costco"]

    public_url: str = ""
    analytics_enabled: bool = False
    analytics_domain: str = ""

    # Brand / profile links (footer + Acerca page). Override via DASHBOARD_*_URL.
    portfolio_url: str = "https://gerardo-vitale.com"
    linkedin_url: str = "https://www.linkedin.com/in/gerardo-vitale-errico/"
    malt_url: str = "https://www.malt.es/profile/gerardovitale"
    github_url: str = "https://github.com/gerardovitale/travel-assistant"
    kofi_url: str = "https://ko-fi.com/fuelprecision"

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        return (init_settings, _CsvListEnvSource(settings_cls), dotenv_settings, file_secret_settings)


settings = Settings()
