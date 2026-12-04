# Spain fuel-price data contract

`spain-fuel-fetcher` is the single source of truth for fetching the Spain government
fuel-price API and normalizing it. This document is the **data contract** between the
government API and the two consuming services (`fuel-ingestor`, `fuel-dashboard`).

- **Source hosts** (`DATA_SOURCE_BASE_URLS`, tried in order, the host that last succeeded first). Per host, curl
  errors/timeouts are retried with backoff; a bad payload (non-JSON, rejected by `validate_api_response`, or older than
  `max_age`) fails over immediately. When every host fails: the last `ValueError` if any host returned a bad payload,
  else `SourceUnavailableError`.
  1. `https://energia.serviciosmin.gob.es/ServiciosRestCarburantes/PreciosCarburantes` (primary)
  2. `https://sedeaplicaciones.minetur.gob.es/ServiciosRESTCarburantes/PreciosCarburantes` (original; HTTP 503 on all
     REST paths since 2026-12-02)

  Callers may pass `base_urls=` (from their own config) to override the list; only `https://` hosts are accepted. The
  package itself reads no environment variables. Ingestor: env `SPAIN_FUEL_API_BASE_URLS` (GitHub repo variable of the
  same name). Dashboard: `DASHBOARD_REALTIME_API_BASE_URLS`.

- **Endpoints** (relative to a host):
  - `EstacionesTerrestres/` — live snapshot (`fetch_raw_data` / `fetch_fuel_stations`)
  - `EstacionesTerrestresHist/{dd-mm-YYYY}` — end-of-day snapshot for a past day, same JSON shape
    (`fetch_historical_fuel_stations`)
- **Transport:** `curl` subprocess (Python's OpenSSL 3.x is blocked by the server's TLS
  fingerprinting; curl's handshake is accepted). Forced `--tlsv1.2 --tls-max 1.2`.
- **Format:** JSON. All values are strings; decimals use a comma (`,`) separator
  (Spanish locale).

## 1. Raw government API response

Top-level object:

| Field               | Type   | Notes                                                                    |
| ------------------- | ------ | ------------------------------------------------------------------------ |
| `ResultadoConsulta` | string | `"OK"` on success; anything else is rejected by `validate_api_response`. |
| `Fecha`             | string | Snapshot time, format `%d/%m/%Y %H:%M:%S`, timezone **Europe/Madrid**.   |
| `ListaEESSPrecio`   | array  | One object per station (see below). Must be a non-empty list.            |
| `Nota`              | string | Free-text metadata note (ignored).                                       |

Each `ListaEESSPrecio` station object (Spanish field names):

| Raw field                            | Output column                     | Type                                 |
| ------------------------------------ | --------------------------------- | ------------------------------------ |
| `C.P.`                               | `zip_code`                        | string                               |
| `IDEESS`                             | `eess_id`                         | string                               |
| `IDCCAA`                             | `ccaa_id`                         | string                               |
| `IDMunicipio`                        | `municipality_id`                 | string                               |
| `IDProvincia`                        | `province_id`                     | string                               |
| `Tipo Venta`                         | `sale_type`                       | string (`P` public / `R` restricted) |
| `Rótulo`                             | `label`                           | string (brand)                       |
| `Dirección`                          | `address`                         | string                               |
| `Municipio`                          | `municipality`                    | string                               |
| `Provincia`                          | `province`                        | string                               |
| `Localidad`                          | `locality`                        | string                               |
| `Latitud`                            | `latitude`                        | float (comma-decimal)                |
| `Longitud (WGS84)`                   | `longitude`                       | float (comma-decimal)                |
| `Precio Biodiesel`                   | `biodiesel_price`                 | float (comma-decimal, may be empty)  |
| `Precio Bioetanol`                   | `bioethanol_price`                | float                                |
| `Precio Gas Natural Comprimido`      | `compressed_natural_gas_price`    | float                                |
| `Precio Gas Natural Licuado`         | `liquefied_natural_gas_price`     | float                                |
| `Precio Gases licuados del petróleo` | `liquefied_petroleum_gases_price` | float                                |
| `Precio Gasoleo A`                   | `diesel_a_price`                  | float                                |
| `Precio Gasoleo B`                   | `diesel_b_price`                  | float                                |
| `Precio Gasoleo Premium`             | `diesel_premium_price`            | float                                |
| `Precio Gasolina 95 E10`             | `gasoline_95_e10_price`           | float                                |
| `Precio Gasolina 95 E5`              | `gasoline_95_e5_price`            | float                                |
| `Precio Gasolina 95 E5 Premium`      | `gasoline_95_e5_premium_price`    | float                                |
| `Precio Gasolina 98 E10`             | `gasoline_98_e10_price`           | float                                |
| `Precio Gasolina 98 E5`              | `gasoline_98_e5_price`            | float                                |
| `Precio Hidrogeno`                   | `hydrogen_price`                  | float                                |

> `Horario` (opening hours) is present in the raw response but intentionally **dropped**
> by the transform — it is not part of the output contract.

## 2. Output DataFrame (the contract consumed by services)

`transform_to_dataframe` / `fetch_fuel_stations` return a pandas DataFrame with exactly
these 28 columns, in this order (`get_expected_columns()`):

```
timestamp, zip_code, eess_id, ccaa_id, municipality_id, province_id, sale_type,
label, address, municipality, province, locality, latitude, longitude,
biodiesel_price, bioethanol_price, compressed_natural_gas_price,
liquefied_natural_gas_price, liquefied_petroleum_gases_price, diesel_a_price,
diesel_b_price, diesel_premium_price, gasoline_95_e10_price, gasoline_95_e5_price,
gasoline_95_e5_premium_price, gasoline_98_e10_price, gasoline_98_e5_price,
hydrogen_price
```

Normalization rules:

- **`timestamp`**: derived from `Fecha`, localized from Europe/Madrid to **UTC**, emitted
  as an ISO-8601 string (e.g. `2024-10-09T20:12:15+00:00`). Constant per snapshot.
  **Historical exception:** the historical endpoint reports `Fecha` as local midnight
  (`02/12/2026 0:00:00` → `2026-12-01T23:00:00+00:00`, the previous UTC day), so
  `fetch_historical_fuel_stations(day)` overrides `timestamp` with
  `day` 12:00 Europe/Madrid in UTC.
- **String columns**: lowercased and stripped.
- **Float columns** (`get_float_columns()` — the 2 coordinates + 14 price columns):
  comma→dot conversion then `pd.to_numeric(..., errors="coerce")`. Empty or invalid
  values become `NaN`.

## 3. Public API

```python
from spain_fuel_api import (
    fetch_fuel_stations,      # fetch (validated, failover) -> transform -> DataFrame (raises)
    fetch_historical_fuel_stations,  # same, for a past day via EstacionesTerrestresHist
    fetch_raw_data,           # curl + retry + host failover + validation -> raw dict
    SourceUnavailableError,   # raised when every host is unreachable
    validate_api_response,    # raise ValueError on malformed response
    transform_to_dataframe,   # raw dict -> normalized DataFrame
    get_renaming_map,
    get_float_columns,
    get_expected_columns,
    DATA_SOURCE_BASE_URLS,
    DATA_SOURCE_DATETIME_FORMAT,
    DATA_SOURCE_TIMEZONE,
)
```

`fetch_*` accept `curl_timeout`, `connect_timeout`, `max_retries`, `retry_base_delay`,
`base_urls`, `max_age` (live only), and `exponential_backoff` (default `True`: delays `base * 2**(attempt-1)`; set `False`
for a fixed `base` delay).

### Service-specific responsibilities (NOT in this package)

- **fuel-ingestor**: `validate_dataframe` (station-count / price-range / coordinate-range
  data-quality checks) and GCS Parquet upload.
- **fuel-dashboard**: graceful-degradation wrapper (`fetch_realtime_stations` returns
  `None` on failure) and the `MIN_EXPECTED_STATIONS` floor.
