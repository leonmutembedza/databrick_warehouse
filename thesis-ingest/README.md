# thesis-ingest

Immutable local bronze ingestion for open multimodal biomedical datasets and a PostgreSQL metadata catalog.

## Run the dashboard locally

The dashboard uses React, TypeScript and Vite for the frontend, with a small Python JSON API for PostgreSQL and Airflow. Run Airflow in Docker if you want to trigger workflows; run the dashboard itself locally in two terminals:

```bash
# Terminal 1: Python API
uv sync
uv run thesis-dashboard-api

# Terminal 2: frontend
cd frontend
npm install
npm run dev
```

Open <http://localhost:5173>. The API listens on <http://localhost:8000>; Vite proxies its `/api` requests. Set `CATALOG_DSN` in `.env`; to trigger Airflow, also set `AIRFLOW_PASSWORD` there. Changes to TSX and CSS hot-reload in the browser without rebuilding Docker images.

For image records in the dataset browser, start the local OHIF viewer in another terminal:

```bash
docker compose -f docker-compose.ohif.yml up -d
```

OHIF is available at <http://localhost:3000>. The dashboard opens it inside the record preview and sends local DICOMweb requests to the Python API. NIH ChestX-ray14 images are PNG, so the API serves a temporary DICOM Secondary Capture representation for OHIF; the original bronze PNG and its catalog checksum remain unchanged. Signal previews use interactive Plotly.js charts (loaded from the Plotly CDN).

## Setup (PowerShell)

```powershell
uv sync
Copy-Item .env.example .env
uv run thesis-ingest db migrate
uv run thesis-ingest db ping
```

Set `CATALOG_DSN` to the Aiven service URI and `BRONZE_ROOT` to the host bronze directory. The catalog stores logical `bronze://dataset/relative/path` URIs, never absolute paths.

## Commands

```powershell
uv run thesis-ingest list
uv run thesis-ingest run bidmc --limit 2
uv run thesis-ingest verify bidmc
uv run thesis-ingest find --dataset bidmc --role waveform --resolve
uv run thesis-ingest report
```

ICBHI requires a manual download because its portal requires login. Set `ICBHI_SOURCE` to the downloaded zip or extracted directory. NIH ChestX-ray14 uses the official Box metadata/archive links; do not use the requester-pays GCS bucket.

Airflow is intended for local Docker Desktop with WSL2. Share the Windows `D:` drive, keep LF line endings, and run `docker compose -f docker-compose.airflow.yml up`.

For Airflow 3, set distinct random values for `AIRFLOW_API_AUTH_JWT_SECRET` and `AIRFLOW_API_SECRET_KEY` in the untracked `.env` before starting Compose. Generate each with `openssl rand -hex 32`. Compose shares the JWT signing key between the scheduler and API server for task execution, and the API key for signed task-log access.

## Verification

Offline tests: `uv run pytest -q`; lint: `uv run ruff check src tests`. PostgreSQL integration requires `TEST_CATALOG_DSN` and an available database.
