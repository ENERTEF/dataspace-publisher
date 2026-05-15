import asyncio
import base64
import json
import logging
import os
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import uuid4

import requests
from fastapi import Depends, FastAPI, Header, HTTPException, Query
from pydantic import BaseModel, Field, model_validator

logging.basicConfig(level=os.getenv("DATASPACE_PUBLISHER_LOG_LEVEL", "INFO"))
LOGGER = logging.getLogger("dataspace_publisher")

JOB_STATUS_PENDING = "pending"
JOB_STATUS_PROCESSING = "processing"
JOB_STATUS_PUBLISHED = "published"
JOB_STATUS_FAILED = "failed"
JOB_STATUS_RETRY_SCHEDULED = "retry_scheduled"


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def as_iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def parse_datetime(value: str | None) -> datetime | None:
    if not value:
        return None
    normalized = value.replace("Z", "+00:00")
    dt = datetime.fromisoformat(normalized)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def require_api_token(authorization: str | None = Header(default=None)) -> str:
    expected = os.getenv("DATASPACE_PUBLISHER_API_TOKEN", "").strip()
    if not expected:
        return "anonymous"
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing bearer token")
    token = authorization.removeprefix("Bearer ").strip()
    if token != expected:
        raise HTTPException(status_code=401, detail="Invalid bearer token")
    return token


@dataclass(frozen=True)
class Settings:
    enabled: bool
    db_path: str
    worker_poll_seconds: float
    max_attempts: int
    retry_delay_seconds: int
    api_token: str | None
    default_service_title: str | None
    default_data_offering_id: str | None
    default_service_code: str | None
    auth_url: str | None
    upload_url: str | None
    username: str | None
    password: str | None
    timeout_seconds: float

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            enabled=str(os.getenv("DATASPACE_PUBLISHER_ENABLED", "true")).strip().lower() in {"1", "true", "yes", "on"},
            db_path=os.getenv("DATASPACE_PUBLISHER_DB_PATH", "/data/dataspace_publisher.db"),
            worker_poll_seconds=float(os.getenv("DATASPACE_PUBLISHER_WORKER_POLL_SECONDS", "30")),
            max_attempts=int(os.getenv("DATASPACE_PUBLISHER_MAX_ATTEMPTS", "5")),
            retry_delay_seconds=int(os.getenv("DATASPACE_PUBLISHER_RETRY_DELAY_SECONDS", "60")),
            api_token=os.getenv("DATASPACE_PUBLISHER_API_TOKEN"),
            default_service_title=os.getenv("DATASPACE_PUBLISHER_DEFAULT_SERVICE_TITLE"),
            default_data_offering_id=os.getenv("DATASPACE_PUBLISHER_DEFAULT_DATA_OFFERING_ID"),
            default_service_code=os.getenv("DATASPACE_PUBLISHER_DEFAULT_SERVICE_CODE"),
            auth_url=os.getenv("DATASPACE_PUBLISHER_AUTH_URL"),
            upload_url=os.getenv("DATASPACE_PUBLISHER_UPLOAD_URL"),
            username=os.getenv("DATASPACE_PUBLISHER_USERNAME"),
            password=os.getenv("DATASPACE_PUBLISHER_PASSWORD"),
            timeout_seconds=float(os.getenv("DATASPACE_PUBLISHER_TIMEOUT_SECONDS", "30")),
        )


class DataspaceError(Exception):
    def __init__(self, message: str, retryable: bool, details: dict[str, Any] | None = None):
        super().__init__(message)
        self.retryable = retryable
        self.details = details or {}


class PublishRequest(BaseModel):
    filename: str = Field(min_length=1)
    description: str = Field(min_length=1)
    content_type: str = Field(default="text/csv", min_length=1)
    payload_text: str | None = None
    payload_base64: str | None = None
    service_title: str | None = None
    data_offering_id: str | None = None
    service_code: str | None = None
    dataspace_username: str | None = None
    dataspace_password: str | None = None

    @model_validator(mode="after")
    def validate_payload(self) -> "PublishRequest":
        if not self.payload_text and not self.payload_base64:
            raise ValueError("Either payload_text or payload_base64 must be provided")
        return self


class QueueResponse(BaseModel):
    accepted: bool
    job_id: str
    status: str


class JobResponse(BaseModel):
    id: str
    status: str
    attempts: int
    max_attempts: int
    filename: str | None
    description: str | None
    content_type: str
    service_title: str
    data_offering_id: str
    service_code: str
    dataspace_username: str | None
    error: str | None
    external_response: dict[str, Any] | None
    created_at: str
    updated_at: str
    next_attempt_at: str
    published_at: str | None


class HealthResponse(BaseModel):
    status: str
    worker_running: bool
    db_path: str


class PublisherService:
    def __init__(self) -> None:
        self.settings = Settings.from_env()
        self._stop_event = asyncio.Event()
        self._worker_task: asyncio.Task | None = None
        self._token: str | None = None
        self._token_identity: tuple[str, str] | None = None
        db_dir = os.path.dirname(self.settings.db_path)
        if db_dir:
            os.makedirs(db_dir, exist_ok=True)
        self.init_db()

    @contextmanager
    def connect(self):
        conn = sqlite3.connect(self.settings.db_path)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
            conn.commit()
        finally:
            conn.close()

    def init_db(self) -> None:
        with self.connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS publish_jobs (
                    id TEXT PRIMARY KEY,
                    payload_text TEXT NOT NULL,
                    content_type TEXT NOT NULL,
                    filename TEXT NOT NULL,
                    description TEXT NOT NULL,
                    service_title TEXT NOT NULL,
                    data_offering_id TEXT NOT NULL,
                    service_code TEXT NOT NULL,
                    dataspace_username TEXT,
                    dataspace_password TEXT,
                    status TEXT NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    max_attempts INTEGER NOT NULL,
                    error TEXT,
                    external_response_json TEXT,
                    next_attempt_at TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    published_at TEXT
                )
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_publish_jobs_status_next_attempt
                ON publish_jobs (status, next_attempt_at)
                """
            )
            columns = {row[1] for row in conn.execute("PRAGMA table_info(publish_jobs)").fetchall()}
            if "dataspace_username" not in columns:
                conn.execute("ALTER TABLE publish_jobs ADD COLUMN dataspace_username TEXT")
            if "dataspace_password" not in columns:
                conn.execute("ALTER TABLE publish_jobs ADD COLUMN dataspace_password TEXT")

    def validate_dataspace_settings(self) -> None:
        missing = [
            name for name, value in {
                "DATASPACE_PUBLISHER_AUTH_URL": self.settings.auth_url,
                "DATASPACE_PUBLISHER_UPLOAD_URL": self.settings.upload_url,
            }.items() if not value
        ]
        if missing:
            raise DataspaceError(f"Missing Dataspace settings: {', '.join(missing)}", retryable=False)

    async def get_dataspace_token(self, username: str, password: str, force_refresh: bool = False) -> str:
        identity = (username, password)
        if self._token and self._token_identity == identity and not force_refresh:
            return self._token
        if force_refresh or self._token_identity != identity:
            self._token = None
            self._token_identity = None
        LOGGER.info("Requesting new Dataspace access token for username %s", username)
        try:
            response = await asyncio.to_thread(
                requests.post,
                self.settings.auth_url,
                json={"username": username, "password": password},
                timeout=self.settings.timeout_seconds,
            )
        except requests.RequestException as exc:
            raise DataspaceError(f"Dataspace auth failed: {exc}", retryable=True) from exc
        if response.status_code >= 500:
            raise DataspaceError(f"Dataspace auth failed with status {response.status_code}", retryable=True, details={"status_code": response.status_code, "body": response.text})
        if response.status_code >= 400:
            raise DataspaceError(f"Dataspace auth rejected with status {response.status_code}", retryable=False, details={"status_code": response.status_code, "body": response.text})
        try:
            payload = response.json()
            self._token = payload["accessToken"]
            self._token_identity = identity
            LOGGER.info("Received new Dataspace access token")
            return self._token
        except (ValueError, KeyError) as exc:
            raise DataspaceError("Dataspace auth response missing accessToken", retryable=False, details={"body": response.text}) from exc

    def dataspace_response_has_invalid_token(self, response: requests.Response) -> bool:
        body = response.text.lower()
        return response.status_code == 401 or "invalid token" in body or '"t_invalid"' in body

    async def publish_to_dataspace(self, row: sqlite3.Row) -> dict[str, Any]:
        self.validate_dataspace_settings()
        username = row["dataspace_username"] or self.settings.username
        password = row["dataspace_password"] or self.settings.password
        if not username or not password:
            raise DataspaceError("Missing Dataspace credentials for job", retryable=False)
        payload_text = row["payload_text"]
        encoded = base64.b64encode(payload_text.encode("utf-8")).decode("utf-8")
        request_payload = {
            "title": row["service_title"],
            "description": row["description"],
            "filename": row["filename"],
            "file": encoded,
            "data_offering_id": row["data_offering_id"],
            "code": row["service_code"],
            "fileSize": len(payload_text.encode("utf-8")),
        }
        for force_refresh in (False, True):
            token = await self.get_dataspace_token(username, password, force_refresh=force_refresh)
            LOGGER.info("Uploading to Dataspace for job %s using %s token", row["id"], "refreshed" if force_refresh else "cached")
            headers = {"Authorization": f"Bearer {token}"}
            try:
                response = await asyncio.to_thread(
                    requests.post,
                    self.settings.upload_url,
                    json=request_payload,
                    headers=headers,
                    timeout=self.settings.timeout_seconds,
                )
            except requests.RequestException as exc:
                raise DataspaceError(f"Dataspace upload failed: {exc}", retryable=True) from exc
            if self.dataspace_response_has_invalid_token(response):
                if not force_refresh:
                    LOGGER.warning("Dataspace token was rejected during upload; refreshing token and retrying once.")
                    self._token = None
                    self._token_identity = None
                    continue
                raise DataspaceError("Dataspace token rejected", retryable=True, details={"status_code": response.status_code, "body": response.text})
            if response.status_code >= 500:
                raise DataspaceError(f"Dataspace upload failed with status {response.status_code}", retryable=True, details={"status_code": response.status_code, "body": response.text})
            if response.status_code >= 400:
                raise DataspaceError(f"Dataspace upload rejected with status {response.status_code}", retryable=False, details={"status_code": response.status_code, "body": response.text})
            try:
                return response.json()
            except ValueError:
                return {"raw": response.text}
        raise DataspaceError("Dataspace upload failed after token refresh", retryable=True)

    async def start(self) -> None:
        if not self.settings.enabled or self._worker_task is not None:
            return
        self._stop_event.clear()
        self._worker_task = asyncio.create_task(self.worker_loop(), name="dataspace-publisher-worker")
        LOGGER.info("Dataspace publisher worker started.")

    async def stop(self) -> None:
        self._stop_event.set()
        if self._worker_task:
            self._worker_task.cancel()
            try:
                await self._worker_task
            except asyncio.CancelledError:
                pass
            self._worker_task = None

    async def worker_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await self.process_pending_jobs()
            except Exception:
                LOGGER.exception("Worker iteration failed")
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=self.settings.worker_poll_seconds)
            except asyncio.TimeoutError:
                continue

    async def process_pending_jobs(self) -> None:
        now_iso = as_iso(utcnow())
        with self.connect() as conn:
            rows = conn.execute(
                """
                SELECT * FROM publish_jobs
                WHERE status IN (?, ?) AND next_attempt_at <= ?
                ORDER BY created_at ASC
                """,
                (JOB_STATUS_PENDING, JOB_STATUS_RETRY_SCHEDULED, now_iso),
            ).fetchall()
        for row in rows:
            await self.process_job(row["id"])

    async def process_job(self, job_id: str) -> None:
        with self.connect() as conn:
            row = conn.execute("SELECT * FROM publish_jobs WHERE id = ?", (job_id,)).fetchone()
            if not row:
                raise HTTPException(status_code=404, detail="Publish job not found")
            if row["status"] == JOB_STATUS_PUBLISHED:
                return
            conn.execute(
                "UPDATE publish_jobs SET status = ?, attempts = attempts + 1, updated_at = ? WHERE id = ?",
                (JOB_STATUS_PROCESSING, as_iso(utcnow()), job_id),
            )
        with self.connect() as conn:
            row = conn.execute("SELECT * FROM publish_jobs WHERE id = ?", (job_id,)).fetchone()
        LOGGER.info("Publishing job %s (%s)", row["id"], row["filename"])
        try:
            response_data = await self.publish_to_dataspace(row)
        except DataspaceError as exc:
            await self.mark_job_failure(row, exc)
            return
        with self.connect() as conn:
            now_iso = as_iso(utcnow())
            conn.execute(
                "UPDATE publish_jobs SET status = ?, error = NULL, external_response_json = ?, updated_at = ?, published_at = ? WHERE id = ?",
                (JOB_STATUS_PUBLISHED, json.dumps(response_data), now_iso, now_iso, job_id),
            )
        LOGGER.info("Publish succeeded for job %s with Dataspace response %s", job_id, response_data)

    async def mark_job_failure(self, row: sqlite3.Row, exc: DataspaceError) -> None:
        attempts = int(row["attempts"]) + 1
        retryable = exc.retryable and attempts < self.settings.max_attempts
        status = JOB_STATUS_RETRY_SCHEDULED if retryable else JOB_STATUS_FAILED
        next_attempt = utcnow() + timedelta(seconds=self.settings.retry_delay_seconds)
        with self.connect() as conn:
            conn.execute(
                "UPDATE publish_jobs SET status = ?, error = ?, external_response_json = ?, updated_at = ?, next_attempt_at = ? WHERE id = ?",
                (
                    status,
                    str(exc),
                    json.dumps(exc.details) if exc.details else None,
                    as_iso(utcnow()),
                    as_iso(next_attempt if retryable else utcnow()),
                    row["id"],
                ),
            )
        LOGGER.warning("Publish failed for job %s: %s", row["id"], exc)

    async def enqueue_publish(self, request: PublishRequest) -> dict[str, Any]:
        payload_text = request.payload_text
        if payload_text is None and request.payload_base64 is not None:
            try:
                payload_text = base64.b64decode(request.payload_base64).decode("utf-8")
            except Exception as exc:
                raise HTTPException(status_code=400, detail=f"Invalid payload_base64: {exc}") from exc
        if payload_text is None:
            raise HTTPException(status_code=400, detail="Missing payload_text or payload_base64")
        service_title = request.service_title or self.settings.default_service_title
        data_offering_id = request.data_offering_id or self.settings.default_data_offering_id
        service_code = request.service_code or self.settings.default_service_code
        dataspace_username = request.dataspace_username or self.settings.username
        dataspace_password = request.dataspace_password or self.settings.password
        missing = [
            name for name, value in {
                "service_title": service_title,
                "data_offering_id": data_offering_id,
                "service_code": service_code,
                "dataspace_username": dataspace_username,
                "dataspace_password": dataspace_password,
            }.items() if not value
        ]
        if missing:
            raise HTTPException(status_code=400, detail=f"Missing publish metadata: {', '.join(missing)}")
        job_id = str(uuid4())
        now_iso = as_iso(utcnow())
        with self.connect() as conn:
            conn.execute(
                """
                INSERT INTO publish_jobs (
                    id, payload_text, content_type, filename, description, service_title,
                    data_offering_id, service_code, dataspace_username, dataspace_password,
                    status, attempts, max_attempts, error,
                    external_response_json, next_attempt_at, created_at, updated_at, published_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, NULL, NULL, ?, ?, ?, NULL)
                """,
                (
                    job_id,
                    payload_text,
                    request.content_type,
                    request.filename,
                    request.description,
                    service_title,
                    data_offering_id,
                    service_code,
                    dataspace_username,
                    dataspace_password,
                    JOB_STATUS_PENDING,
                    self.settings.max_attempts,
                    now_iso,
                    now_iso,
                    now_iso,
                ),
            )
        return {"accepted": True, "job_id": job_id, "status": JOB_STATUS_PENDING}

    def list_jobs(self, limit: int = 50) -> list[dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute("SELECT * FROM publish_jobs ORDER BY created_at DESC LIMIT ?", (limit,)).fetchall()
        return [self.row_to_job_response(row) for row in rows]

    def get_job(self, job_id: str) -> dict[str, Any]:
        with self.connect() as conn:
            row = conn.execute("SELECT * FROM publish_jobs WHERE id = ?", (job_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Publish job not found")
        return self.row_to_job_response(row)

    def retry_job(self, job_id: str) -> dict[str, Any]:
        with self.connect() as conn:
            row = conn.execute("SELECT * FROM publish_jobs WHERE id = ?", (job_id,)).fetchone()
            if not row:
                raise HTTPException(status_code=404, detail="Publish job not found")
            now_iso = as_iso(utcnow())
            conn.execute(
                "UPDATE publish_jobs SET status = ?, error = NULL, updated_at = ?, next_attempt_at = ? WHERE id = ?",
                (JOB_STATUS_PENDING, now_iso, now_iso, job_id),
            )
            row = conn.execute("SELECT * FROM publish_jobs WHERE id = ?", (job_id,)).fetchone()
        return self.row_to_job_response(row)

    def row_to_job_response(self, row: sqlite3.Row) -> dict[str, Any]:
        external = None
        if row["external_response_json"]:
            try:
                external = json.loads(row["external_response_json"])
            except ValueError:
                external = {"raw": row["external_response_json"]}
        return {
            "id": row["id"],
            "status": row["status"],
            "attempts": row["attempts"],
            "max_attempts": row["max_attempts"],
            "filename": row["filename"],
            "description": row["description"],
            "content_type": row["content_type"],
            "service_title": row["service_title"],
            "data_offering_id": row["data_offering_id"],
            "service_code": row["service_code"],
            "dataspace_username": row["dataspace_username"],
            "error": row["error"],
            "external_response": external,
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
            "next_attempt_at": row["next_attempt_at"],
            "published_at": row["published_at"],
        }

    def health(self) -> dict[str, Any]:
        return {
            "status": "ok",
            "worker_running": self._worker_task is not None and not self._worker_task.done(),
            "db_path": self.settings.db_path,
        }


service = PublisherService()
app = FastAPI(title="Dataspace Publisher")


@app.on_event("startup")
async def startup_event() -> None:
    await service.start()


@app.on_event("shutdown")
async def shutdown_event() -> None:
    await service.stop()


@app.get("/health", response_model=HealthResponse)
async def health() -> dict[str, Any]:
    return service.health()


@app.post("/publish", response_model=QueueResponse, dependencies=[Depends(require_api_token)])
async def publish(request: PublishRequest) -> dict[str, Any]:
    return await service.enqueue_publish(request)


@app.get("/publish-jobs", response_model=list[JobResponse], dependencies=[Depends(require_api_token)])
async def list_publish_jobs(limit: int = Query(default=50, ge=1, le=200)) -> list[dict[str, Any]]:
    return service.list_jobs(limit)


@app.get("/publish-jobs/{job_id}", response_model=JobResponse, dependencies=[Depends(require_api_token)])
async def get_publish_job(job_id: str) -> dict[str, Any]:
    return service.get_job(job_id)


@app.post("/publish-jobs/{job_id}/retry", response_model=JobResponse, dependencies=[Depends(require_api_token)])
async def retry_publish_job(job_id: str) -> dict[str, Any]:
    return service.retry_job(job_id)
