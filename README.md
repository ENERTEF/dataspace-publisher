# Dataspace Publisher

Standalone service for publishing files into the Dataspace connector.

Lightweight HTTP API for pushing CSV, JSON, or other text payloads into Dataspace with a local retryable outbox.

It exposes a small HTTP API to queue publish jobs, retry failed jobs, and inspect job history. The service stores its outbox in a local SQLite database and retries connector failures automatically.

## Features

- Standalone FastAPI service
- Local SQLite outbox for publish jobs
- Automatic retries with backoff
- Dataspace token caching with refresh on invalid token
- Per-request Dataspace username/password overrides
- Test payload and helper script included

## Endpoints

- `GET /health`
- `POST /publish`
- `GET /publish-jobs`
- `GET /publish-jobs/{job_id}`
- `POST /publish-jobs/{job_id}/retry`

## Configuration

Copy `.env.example` and set:

- `DATASPACE_PUBLISHER_API_TOKEN`
- `DATASPACE_PUBLISHER_AUTH_URL`
- `DATASPACE_PUBLISHER_UPLOAD_URL`

Optional default Dataspace connector credentials:

- `DATASPACE_PUBLISHER_USERNAME`
- `DATASPACE_PUBLISHER_PASSWORD`

Optional defaults for incoming jobs:

- `DATASPACE_PUBLISHER_DEFAULT_SERVICE_TITLE`
- `DATASPACE_PUBLISHER_DEFAULT_DATA_OFFERING_ID`
- `DATASPACE_PUBLISHER_DEFAULT_SERVICE_CODE`

## Run locally

```bash
cd dataspace_publisher
cp .env.example .env
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
uvicorn main:app --host 0.0.0.0 --port 8000
```

## Run with Docker

```bash
cd dataspace_publisher
docker build -t dataspace-publisher .
docker run --rm -p 8013:8000 --env-file .env dataspace-publisher
```

## Run with Docker Compose

```bash
cd dataspace_publisher
cp .env.example .env
docker compose up --build -d
```

## Publish a file

Request body fields:

The service supports two modes for Dataspace credentials:

- Global default credentials from `.env`
- Per-request credentials supplied in the publish request body

If a request includes `dataspace_username` and `dataspace_password`, those credentials are used for that specific publish job. If they are omitted, the service falls back to `DATASPACE_PUBLISHER_USERNAME` and `DATASPACE_PUBLISHER_PASSWORD` from the environment.

In other words:

- If you already set `DATASPACE_PUBLISHER_USERNAME` and `DATASPACE_PUBLISHER_PASSWORD` in `.env`, you do not need to send them again in the JSON body.
- Only include `dataspace_username` and `dataspace_password` in the request when you want to publish with a different Dataspace account for that specific job.

Service metadata can also be dynamic per request:

- `service_title`
- `data_offering_id`
- `service_code`

- `filename`: output filename shown in Dataspace
- `description`: human-readable description
- `content_type`: MIME type, for example `text/csv` or `application/json`
- `payload_text`: raw file content as UTF-8 text
- `payload_base64`: optional alternative to `payload_text`
- `service_title`: optional override; falls back to env default
- `data_offering_id`: optional override; falls back to env default
- `service_code`: optional override; falls back to env default
- `dataspace_username`: optional Dataspace connector username for this specific job
- `dataspace_password`: optional Dataspace connector password for this specific job

### Using default credentials from `.env`

If the service already has default Dataspace credentials in `.env`, a minimal request can be:

```json
{
  "filename": "hello_dataspace.csv",
  "description": "Standalone Dataspace publisher test payload",
  "content_type": "text/csv",
  "payload_text": "datetime,value\n2026-05-15T23:00:00Z,42\n",
  "service_title": "OASIS - ENERTEF",
  "data_offering_id": "99917972-b283-4b5e-a5cb-240cbc16b28c",
  "service_code": "03"
}
```

### Using per-request Dataspace credentials

If you want a specific publish job to use a different Dataspace account, include:

```json
{
  "filename": "hello_dataspace.csv",
  "description": "Standalone Dataspace publisher test payload",
  "content_type": "text/csv",
  "payload_text": "datetime,value\n2026-05-15T23:00:00Z,42\n",
  "service_title": "OASIS - ENERTEF",
  "data_offering_id": "99917972-b283-4b5e-a5cb-240cbc16b28c",
  "service_code": "03",
  "dataspace_username": "replace-with-your-dataspace-username",
  "dataspace_password": "replace-with-your-dataspace-password"
}
```

Example with curl using default `.env` credentials:

```bash
curl -X POST http://localhost:8013/publish \
  -H "Authorization: Bearer replace-with-your-shared-api-token" \
  -H "Content-Type: application/json" \
  --data @examples/test_publish_request.json
```

Example with curl using per-request Dataspace credentials:

```bash
curl -X POST http://localhost:8013/publish \
  -H "Authorization: Bearer replace-with-your-shared-api-token" \
  -H "Content-Type: application/json" \
  --data @examples/test_publish_request_with_credentials.json
```

Example with Python helper using default `.env` credentials:

```bash
cd dataspace_publisher
export DATASPACE_PUBLISHER_API_URL=http://localhost:8013
export DATASPACE_PUBLISHER_API_TOKEN=replace-with-your-shared-api-token
python scripts/test_publish.py
```

Example with Python helper using per-request credentials:

```bash
cd dataspace_publisher
export DATASPACE_PUBLISHER_API_URL=http://localhost:8013
export DATASPACE_PUBLISHER_API_TOKEN=replace-with-your-shared-api-token
python scripts/test_publish.py examples/test_publish_request_with_credentials.json
```
```

## Example response

```json
{
  "accepted": true,
  "job_id": "...",
  "status": "pending"
}
```

## Notes

- `payload_text` is best for CSV/JSON/text payloads.
- Use `payload_base64` when you already have encoded content.
- The worker will keep retrying transient connector failures until `DATASPACE_PUBLISHER_MAX_ATTEMPTS` is reached.
- Job responses include the Dataspace username used for the publish job, but never expose the password.

## Extract to a Separate Repository

This folder is self-contained and can be moved into its own Git repository. It already includes:

- `main.py`
- `requirements.txt`
- `Dockerfile`
- `.env.example`
- `docker-compose.yml`
- `.gitignore`
- `examples/`
- `scripts/`

Typical bootstrap steps after copying the folder:

```bash
git init
git add .
git commit -m "Initial standalone dataspace publisher"
git branch -M main
git remote add origin <your-gitlab-url>
git push -u origin main
```

## License

This project is distributed under the MIT License. See [LICENSE](LICENSE).
