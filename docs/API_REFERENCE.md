# API Reference

## Base URL

- Local / Docker default: `http://localhost:9001`

## Endpoints

### `GET /health`

Health check endpoint.

Response:

```json
{
  "status": "healthy"
}
```

### `POST /uploads`

Accepts multipart upload and forwards media to media server, then optionally triggers ingestion.

Form fields:
- `file` (required): `.mp4` or `.ts`
- `stream_id` (required)
- `stream_name` (required)
- `timestamp` (optional, ISO-8601; defaults to current server time)
- `source` (optional)

Example:

```bash
curl -X POST http://localhost:9001/uploads \
  -F "file=@/path/to/recording.mp4" \
  -F "stream_id=123" \
  -F "stream_name=citizen_tv" \
  -F "timestamp=2026-03-13T13:00:00"
```

Success response:

```json
{
  "success": true,
  "message": "Uploaded and queued for processing",
  "media_server": {
    "success": true
  }
}
```

Validation error (unsupported extension):

```json
{
  "detail": "File must be a .ts or .mp4 file"
}
```

Upload failure response:

```json
{
  "success": false,
  "message": "Upload to media server failed",
  "details": {}
}
```

## Notes

- Uploaded file is written to a temporary path and deleted after processing.
- Ingestion trigger depends on `AUDIOVISUAL_API_URI` and ingestion configuration.
- Transport calls use `httpx` with certificate verification disabled in current implementation.
