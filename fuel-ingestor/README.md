# fuel-ingestor

Cloud Run Job that ingests daily fuel station prices from Spain's government REST API and stores them as Parquet files in Google Cloud Storage.

## How It Works

1. **Fetch** -- downloads JSON from Spain's fuel-price REST API via `spain_fuel_api` (primary host `energia.serviciosmin.gob.es`, failover to `sedeaplicaciones.minetur.gob.es`; see `spain-fuel-fetcher/SCHEMA.md`)
2. **Transform** -- maps Spanish column names to English, normalizes prices, adds timestamps (`entity.py`)
3. **Validate** -- checks the resulting DataFrame for consistency
4. **Store** -- writes Parquet to GCS bucket
5. **Gap-fill** -- for each of the last 7 days (excluding today) with no raw file in GCS, fetches the day's end-of-day snapshot from the historical endpoint and writes `spain_fuel_prices_<day>T11:00:00.parquet`. Gap-fill stops early if the source is unreachable. The job fails only if the live fetch fails _and_ gap-fill writes nothing; any other problem (live failure, incomplete gap-fill, stale live snapshot) is written to the job summary.
6. **Aggregate catch-up** -- the aggregator also processes any raw day from the last 7 days that has no `province_daily_stats` rows yet, so gap-filled days reach the aggregates.

Config (env, all optional): `SPAIN_FUEL_API_BASE_URLS` (override gov API hosts; set as a GitHub repo variable), `INGESTOR_MAX_SNAPSHOT_AGE_HOURS` (36; a staler live snapshot fails over to the next host). The 7-day window is `raw_store.RECENT_RAW_LOOKBACK_DAYS`, shared by gap-fill and aggregator catch-up.

## Project Structure

```
app/
  main.py              Entry point, orchestrates the pipeline
  spain_fuel_price.py  API fetch, DataFrame creation, validation, GCS upload
  entity.py            Column mapping and transformation logic
  aggregator.py        Post-ingestion statistics (run separately via CI)
  backfill.py          Historical data recovery utility
  local_run.py         Local execution wrapper (writes to output/)
tests/
  fixture.py           Shared test data
  test_*.py            Unit tests
```

## Setup

```bash
cd fuel-ingestor && uv sync --dev
```

Or from the project root: `make setup`

## Usage

Run locally via Docker (writes output to `output/`):

```bash
make fuel-ingestor.run
```

In production, the ingestor runs as a Cloud Run Job triggered daily at 05:00 UTC by GitHub Actions (`trigger-ingestor.yaml`).

## Testing

Docker (CI parity):

```bash
make fuel-ingestor.test
```

Local (faster iteration):

```bash
make fuel-ingestor.test-local
```

## Dependencies

| Package              | Version |
| -------------------- | ------- |
| pandas               | 2.2.3   |
| google-cloud-storage | 2.18.2  |
| requests             | 2.32.3  |
| pytz                 | 2025.2  |
| pyarrow              | 18.1.0  |
