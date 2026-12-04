# CLAUDE.md

## CONTEXT

- Stack: Python 3.13, FastAPI + Jinja2 (dashboard), pandas + DuckDB, GCP (GitHub Actions + GCS for ingestor), Terraform
- Purpose: fetch Spain fuel station prices from gov API, store Parquet in GCS, serve via FastAPI dashboard
- Deployment split: **fuel-ingestor** runs in GitHub Actions (`trigger-ingestor.yaml`, daily cron) writing Parquet to
  GCS; **fuel-dashboard** runs self-hosted on a Raspberry Pi 5 (arm64, Docker). Dashboard reads Parquet from GCS.
- Key constraints: Docker tests CI source of truth; pre-commit enforces black (120) + flake8 (120) + import order
- `fuel-ingestor/` active; `ingest-fuel-prices/` legacy — don't extend
- **uv workspace** at repo root (`pyproject.toml` `[tool.uv.workspace]`, single root `uv.lock`). Members:
  `spain-fuel-fetcher`, `fuel-ingestor`, `fuel-dashboard`. Docker build context for all services = **repo root**
  (Dockerfiles `COPY` the root lock + `spain-fuel-fetcher/`); CI build/test jobs are inlined in `deploy.yaml`.
- GCP project: `travel-assistant-417315`, region: `europe-southwest1`, resource prefix: `travass`
- Git: work directly on `main`, leave changes uncommitted. Do NOT create branches or commit/push unless explicitly
  asked.

## Architecture

- **fuel-ingestor/** — runs in GitHub Actions, daily cron (`trigger-ingestor.yaml`) via `run-python-job-reusable.yaml`.
  Entry: `app/ingestor/main.py`. Fetches live snapshot, then gap-fills missing raw days (last 7, excl. today) from the
  gov API's historical endpoint. Fails only if live fails and gap-fill writes nothing. Aggregator catches up any raw day
  in the last 7 without `province_daily_stats` rows (incremental path otherwise reads only the newest raw file).
- **fuel-dashboard/** — FastAPI + Jinja2 templates. Entry: `app/main.py`. Deployed on a **Raspberry Pi 5** (arm64,
  Docker container), not Cloud Run. Runs unoptimized CPython (no `-O`), so `assert` statements stay active.
- **spain-fuel-fetcher/** — shared package (`spain_fuel_api`): single source of truth for fetching/validating/
  transforming the gov API. Both services import it (`fetch_fuel_stations`, schema maps). Data contract in
  `spain-fuel-fetcher/SCHEMA.md`. Curl-based fetch lives here; do NOT re-add fetch/transform code to the services. Host
  failover: `DATA_SOURCE_BASE_URLS` (mirror `energia.serviciosmin.gob.es` first; original `sedeaplicaciones` 503'd from
  2026-12-02). Package reads no env; callers pass `base_urls` (ingestor env/repo var `SPAIN_FUEL_API_BASE_URLS`,
  dashboard `DASHBOARD_REALTIME_API_BASE_URLS`).
- **ingest-fuel-prices/** — Cloud Function (legacy, HTTP-triggered)
- **infra/** — Terraform: GCS bucket, service accounts, IAM
- Pipeline: fetch JSON (Spain fuel API, via `spain_fuel_api`) → transform with pandas → upload Parquet to GCS
- Deployment: push to `main` → Docker test → build & push image (`deploy.yaml`) → Terraform apply

## Commands

```bash
make sync                       # install deps for all services (uv)
make test-local                 # fast local tests (no Docker) + Playwright UI tests
make fuel-ingestor.test         # Docker-based CI tests
make fuel-dashboard.test        # Docker-based CI tests
make backend.run                # terraform init + plan + apply
cd <service> && uv add <pkg>    # add dependency
```

## Code Style

- black (120), flake8 (120), reorder-python-imports — enforced by pre-commit
- Native Python 3.13 generics: `list[X]`, `dict[K, V]`, `X | None` — no `from typing import List/Dict/Optional`
- Run `pre-commit run --all-files` before committing

## Service Details

### fuel-dashboard

- API routes: `app/api/router.py` (FastAPI + slowapi rate limiting, Pydantic schemas in `app/api/schemas.py`)
- Business logic: `app/services/` (station queries, trip planner, forecast, geocoding, routing)
- UI: `app/web/templates/` (Jinja2 — `search.html`, `trip.html`, `insights.html`, `loading.html`) + `app/web/static/`
- Data: `app/data/` — `duckdb_engine.py` (in-memory DuckDB queries), `gcs_client.py` (Parquet cache),
  `geojson_loader.py`, `cache.py` (background refresh threads), `realtime_client.py`
- Config: `app/config.py` (pydantic-settings, env prefix `DASHBOARD_*`)
- UI test mode: `app/ui_test_support.py` — fixture responses when `DASHBOARD_UI_TEST_MODE=true`
- Playwright E2E tests: `tests/ui/` — run via `make fuel-dashboard.ui-test`

### fuel-ingestor

- Pipeline: `app/ingestor/spain_fuel_price.py` (fetch API) → `app/ingestor/entity.py` (transform/map columns) → GCS
  upload
- Aggregation: `app/aggregator/` — pipelines in `pipelines/` (`zip_code_stats.py`, `province_stats.py`,
  `brand_stats.py`, `day_of_week_stats.py`, `ingestion_stats.py`), reports in `reports/` (`brand_win_rate.py`,
  `brand_comparison.py`, `brand_scorecard.py` — last 90 days by province, feeds /insights Marcas)
- Aggregation triggered via `run-aggregation.yaml` GitHub Actions workflow
- Backfill: `app/aggregator/backfill.py`
- Report inventory (queries, grain, questions, endpoints): `docs/REPORTS.md`

## Adding Features

**Follow `docs/CONVENTIONS.md`** for planning, vertical slices, feature flags, testing, Definition of Done and release.
Summary:

1. Add tests in `tests/` — use `tests/fixture.py` for shared unit test data
2. Dashboard endpoints: route in `app/api/router.py`, logic in `app/services/`, test in `tests/`
3. Dashboard UI: Jinja2 templates in `app/web/templates/`, static in `app/web/static/`
4. Ingestor changes: extend at right stage (`ingestor/` for fetch/transform, `aggregator/pipelines/` for stats)
5. Run `pre-commit run --all-files` before committing
6. Docker-based tests (`make <service>.test`) CI source of truth

## Troubleshooting

- Pre-commit formatting fails: `black --line-length 120 <file>` + `reorder-python-imports --py313-plus <file>`
- Docker test fails but local passes: check `Dockerfile.test`
- Terraform state issues: `make backend.init`
