import pytz

# Hosts serving the same REST service, tried in order. The original sedeaplicaciones host returned HTTP 503 on every
# REST path from 2026-12-02; the energia.serviciosmin mirror serves the identical JSON contract. Services can override
# the list from their own config (ingestor: SPAIN_FUEL_API_BASE_URLS; dashboard: DASHBOARD_REALTIME_API_BASE_URLS).
DATA_SOURCE_BASE_URLS: tuple[str, ...] = (
    "https://energia.serviciosmin.gob.es/ServiciosRestCarburantes/PreciosCarburantes",
    "https://sedeaplicaciones.minetur.gob.es/ServiciosRESTCarburantes/PreciosCarburantes",
)
STATIONS_PATH = "EstacionesTerrestres/"
HISTORICAL_PATH = "EstacionesTerrestresHist/{date}"
HISTORICAL_DATE_FORMAT = "%d-%m-%Y"
DATA_SOURCE_DATETIME_FORMAT = "%d/%m/%Y %H:%M:%S"
DATA_SOURCE_TIMEZONE = pytz.timezone("Europe/Madrid")
USER_AGENT = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
