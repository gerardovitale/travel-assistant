from datetime import datetime
from datetime import timedelta
from datetime import timezone

from spain_fuel_api.constants import DATA_SOURCE_DATETIME_FORMAT
from spain_fuel_api.constants import DATA_SOURCE_TIMEZONE


def fecha_to_utc(fecha: str) -> datetime:
    """Parse the API 'Fecha' (Europe/Madrid, DATA_SOURCE_DATETIME_FORMAT) into an aware UTC datetime."""
    local_dt = datetime.strptime(fecha, DATA_SOURCE_DATETIME_FORMAT)
    return DATA_SOURCE_TIMEZONE.localize(local_dt).astimezone(timezone.utc)


def validate_api_response(raw_data: dict, max_age: timedelta | None = None) -> None:
    """Validate the raw government API response structure. Raises ValueError on problems.

    With max_age, also rejects a snapshot whose Fecha is older than max_age (stale host/cache).
    """
    status = raw_data.get("ResultadoConsulta")
    if status != "OK":
        raise ValueError(f"API returned non-OK status: {status!r}")

    stations = raw_data.get("ListaEESSPrecio")
    if not stations or not isinstance(stations, list):
        raise ValueError(f"API response missing or empty 'ListaEESSPrecio' (got {type(stations).__name__})")

    fecha = raw_data.get("Fecha")
    if not fecha:
        raise ValueError("API response missing 'Fecha' field")
    try:
        snapshot_utc = fecha_to_utc(fecha)
    except ValueError:
        raise ValueError(f"API 'Fecha' field has unexpected format: {fecha!r}")

    if max_age is not None:
        age = datetime.now(timezone.utc) - snapshot_utc
        if age > max_age:
            raise ValueError(f"Stale snapshot: Fecha {fecha!r} is {age} old (max {max_age})")
