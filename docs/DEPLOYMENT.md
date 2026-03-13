# Deployment Guide

This service uploads TV recordings into o2 monitor media workflows and optionally triggers downstream audiovisual ingestion.

## Runtime Modes

- Batch mode: scans directories and uploads all discovered `.ts` / `.mp4` files.
- API mode: accepts multipart uploads on `POST /uploads`.

## Prerequisites

- Python `3.10+` (recommended `3.11`)
- `ffmpeg` and `ffprobe` available on PATH
- Reachable media server (`MEDIASERVER_URI`)
- Reachable audiovisual ingestion API (`AUDIOVISUAL_API_URI`) when ingestion is enabled

## Local Setup

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
cp .env.upload.example .env.upload
source .env.upload
```

## Run Batch Upload

```bash
source .env.upload
python upload_tv_files.py
```

## Run HTTP Upload API

```bash
source .env.upload
uvicorn upload_service_api:app --host 0.0.0.0 --port 9001
```

## Docker Compose

```bash
docker compose up -d --build
```

Default API URL:
- `http://localhost:9001`

## Systemd Deployment

Available units are under `systemd/`.

Common setup:

```bash
sudo cp systemd/*.service /etc/systemd/system/
sudo cp systemd/*.timer /etc/systemd/system/
sudo systemctl daemon-reload
```

Examples:

```bash
sudo systemctl enable --now upload-service.service
sudo systemctl enable --now upload-tv-batch.timer
sudo systemctl enable --now upload-tv-scheduled.timer
```

## Troubleshooting

### `ValueError: MEDIASERVER_URI is required for uploads`

Cause:
- Required environment variable is missing.

Fix:
- Ensure `.env.upload` is sourced and includes `MEDIASERVER_URI`.

### `ffprobe not found` or conversion failures

Cause:
- `ffmpeg` tools are missing from PATH.

Fix:
- Install `ffmpeg` on host, or run via Docker image that already includes it.

### Upload succeeds but ingestion does not trigger

Cause:
- `AUDIOVISUAL_API_URI` missing/unreachable, or ingestion disabled.

Fix:
- Verify `AUDIOVISUAL_API_URI` and set `SKIP_INGESTION=false`.
- Check remote API endpoint `/ingestion` reachability.

### Connection errors to GraphQL/media server

Cause:
- Incorrect URI, DNS mismatch, or service unavailable.

Fix:
- Validate `GRAPHQL_URI` and `MEDIASERVER_URI` values.
- Verify network and service health from the same runtime environment.

## Verification Checklist

- `GET /health` returns `{"status":"healthy"}`.
- Batch run logs discovered files and upload outcomes.
- Uploaded files are visible on media server storage.
- Ingestion requests are accepted when enabled.
