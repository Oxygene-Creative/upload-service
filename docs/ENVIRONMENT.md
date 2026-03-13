# Environment Variables

Configuration is read from process environment (commonly via `.env.upload`).

## Required

- `GRAPHQL_URI`: GraphQL endpoint used for stream metadata lookup.
- `GRAPHQL_API_KEY`: API key for GraphQL requests.
- `MEDIASERVER_URI`: Base URL for media uploads (used by `upload_client.py`).
- `AUDIOVISUAL_API_URI`: Base URL for ingestion trigger calls.

At least one recording source strategy should be configured:
- `LOCAL_RECORDING_DIR` (base directory scan), or
- `TARGET_DIRECTORIES` (explicit comma-separated directories), or
- `BASE_RECORDING_DIR` (with daily date folder logic).

## Recording Source Selection

- `LOCAL_RECORDING_DIR`: Root directory containing recordings.
- `TARGET_DIRECTORIES`: Comma-separated explicit directories to process.
- `BASE_RECORDING_DIR`: Base path for date-partitioned directories.
- `DAILY_RECORDING_DATE`: Override date for daily directory mode.
- `DAILY_RECORDING_DATE_FORMAT`: Date format when no explicit date is set. Default: `%Y-%m-%d`.

## Processing Flags

- `SKIP_TS_CONVERSION`: Skip TS to MP4 conversion when `true`.
- `SKIP_INGESTION`: Upload only; do not trigger ingestion.
- `RECURSIVE_SCAN`: Recursively scan directories. Default: `true`.
- `WAIT_FOR_COMPLETION`: Wait for ES completion signal. Default: `true`.
- `SKIP_VERIFICATION`: Skip post-upload verification checks.
- `SKIP_DELETION`: Keep converted/intermediate files on disk.
- `DAILY_ONLY`: Restrict processing to daily folder mode.

## Elastic Completion Polling

- `ELASTIC_NODE`: Elastic endpoint.
- `ELASTIC_API_KEY`: Elastic API key.
- `ELASTIC_INDEX_PATTERN`: Index pattern, default `tv_*`.
- `COMPLETION_POLL_SECONDS`: Poll interval, default `30`.
- `COMPLETION_TIMEOUT_SECONDS`: Timeout, default `7200`.

## Upload/Ingestion Tuning

- `INGESTION_BUCKET`: Target storage bucket name. Default: `audiovisual-streams`.
- `INGESTION_TRIGGER_DELAY_SECONDS`: Delay before ingestion call. Default: `0`.
- `MANIFEST_PATH`: Optional manifest file tracking processed status.

## API Runtime

- `UPLOAD_SERVICE_PORT`: API port for `upload_service_api.py` (Docker compose default: `9001`).
- `LOG_LEVEL`: Logging level for API and batch scripts.
