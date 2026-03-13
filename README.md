# Upload Service

Media upload gateway for o2 monitor.
It supports both batch processing of local recordings and an HTTP endpoint for direct multipart uploads, then optionally triggers audiovisual ingestion.

## Stack

- FastAPI + Uvicorn (`upload_service_api.py`)
- Python async upload pipeline (`upload_tv_files.py`, `upload_client.py`)
- `ffprobe` / `ffmpeg` for stream checks and conversion workflows
- Docker Compose and optional systemd timers/services for scheduling

## Quick Start

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
cp .env.upload.example .env.upload
source .env.upload
```

Run batch mode:

```bash
python upload_tv_files.py
```

Run API mode:

```bash
uvicorn upload_service_api:app --host 0.0.0.0 --port 9001
```

Run with Docker Compose:

```bash
docker compose up -d --build
```

## What It Handles

- Scans configured recording directories for `.ts` / `.mp4` files
- Validates streams and performs TS-to-MP4 conversion (configurable)
- Uploads finalized media to media server endpoints
- Optionally triggers audiovisual ingestion callbacks
- Supports scheduled execution via systemd service/timer units

## Documentation

- Deployment guide: `docs/DEPLOYMENT.md`
- Environment variables: `docs/ENVIRONMENT.md`
- API reference: `docs/API_REFERENCE.md`