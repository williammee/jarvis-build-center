"""
api_server.py
=============
Bill's HTTP ingestion layer for Jarvis events.

Exposes:
    POST /api/jarvis/ingestEvent   ← Jarvis calls this every cycle
    GET  /api/health               ← load-balancer / monitoring probe
    GET  /api/stats                ← live queue + ingestion counters

Architecture:
    Jarvis  ──POST JSON──►  FastAPI endpoint
                                │  validates with Pydantic
                                │  puts onto asyncio.Queue  (non-blocking, < 1 ms)
                                ▼
                         IngestionWorker  (background drain task)
                                │  batches rows, retries, overflow file
                                ▼
                         PostgreSQL / TimescaleDB  (jarvis_events hypertable)

Start:
    uvicorn api_server:app --host 0.0.0.0 --port 8080 --workers 1

    # With auto-reload in dev:
    uvicorn api_server:app --host 0.0.0.0 --port 8080 --reload

Dependencies:
    pip install fastapi uvicorn[standard] asyncpg pydantic

Environment variables:
    DB_DSN          postgresql://user:pass@host:5432/dbname
    API_KEY         shared secret Jarvis sends in X-Api-Key header (optional)
    WORKER_ID       jarvis-worker-1
    BATCH_SIZE      100
    FLUSH_INTERVAL  0.1
    QUEUE_MAXSIZE   5000
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Optional

import asyncpg
from fastapi import FastAPI, Header, HTTPException, Request, status
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, field_validator

log = logging.getLogger("jarvis.api")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(name)s  %(message)s",
)

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

DB_DSN          = os.getenv("DB_DSN",           "postgresql://jarvis:jarvis@localhost:5432/jarvis_db")
API_KEY         = os.getenv("API_KEY",          "")          # empty = no auth (dev mode)
WORKER_ID       = os.getenv("WORKER_ID",        "api-worker-1")
BATCH_SIZE      = int(os.getenv("BATCH_SIZE",   "100"))
FLUSH_INTERVAL  = float(os.getenv("FLUSH_INTERVAL", "0.1"))  # seconds
QUEUE_MAXSIZE   = int(os.getenv("QUEUE_MAXSIZE","5000"))
OVERFLOW_FILE   = os.getenv("OVERFLOW_FILE",    "/tmp/jarvis_overflow.ndjson")
RETRY_MAX       = int(os.getenv("RETRY_MAX",    "5"))
RETRY_BASE_S    = float(os.getenv("RETRY_BASE_S","0.5"))

# ---------------------------------------------------------------------------
# Pydantic models  (mirror the Jarvis payload exactly)
# ---------------------------------------------------------------------------

class ValveTiming(BaseModel):
    hall_offset: Optional[int] = None   # µs
    valve_close: Optional[int] = None   # µs


class PressureSpike(BaseModel):
    peak_psi:       Optional[float] = None
    rise_time_us:   Optional[int]   = None
    fall_time_us:   Optional[int]   = None
    width_us:       Optional[int]   = None
    slope:          Optional[float] = None
    symmetry:       Optional[float] = Field(None, ge=0.0, le=1.0)
    energy_index:   Optional[float] = None
    classification: Optional[str]   = None     # "normal" | "early" | "late" …


class BubbleEvent(BaseModel):
    collapse_intensity: Optional[float] = None
    collapse_time_us:   Optional[int]   = None
    morphology_class:   Optional[str]   = None  # "A" | "B" | "C" | "D" …
    frame_index:        Optional[int]   = None


class Neutron(BaseModel):
    counts:      Optional[int]  = Field(None, ge=0)
    coincidence: Optional[bool] = None


class Flags(BaseModel):
    anomaly: bool = False
    notes:   str  = ""


class JarvisEvent(BaseModel):
    """
    Exact schema of the Jarvis POST /api/jarvis/ingestEvent body.
    All nested objects match the JSON structure Jarvis produces.
    """
    cycle_id:       int
    timestamp:      datetime            # ISO-8601, tz-aware preferred
    rpm:            Optional[float]     = None
    valve_timing:   Optional[ValveTiming]   = None
    pressure_spike: Optional[PressureSpike] = None
    bubble_event:   Optional[BubbleEvent]   = None
    neutron:        Optional[Neutron]       = None
    flags:          Optional[Flags]         = None

    @field_validator("timestamp", mode="before")
    @classmethod
    def ensure_tz(cls, v):
        """Make timestamp timezone-aware if naive (assume UTC)."""
        if isinstance(v, str):
            dt = datetime.fromisoformat(v.replace("Z", "+00:00"))
        else:
            dt = v
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt


# ---------------------------------------------------------------------------
# INSERT SQL (idempotent)
# ---------------------------------------------------------------------------

_INSERT_SQL = """
INSERT INTO jarvis_events (
    cycle_id, ts, rpm,
    hall_offset_us, valve_close_us,
    peak_psi, rise_time_us, fall_time_us, width_us,
    slope, symmetry, energy_index, spike_classification,
    collapse_intensity, collapse_time_us, morphology_class, frame_index,
    neutron_counts, neutron_coincidence,
    anomaly, notes,
    session_id
) VALUES (
    $1,$2,$3,
    $4,$5,
    $6,$7,$8,$9,
    $10,$11,$12,$13,
    $14,$15,$16,$17,
    $18,$19,
    $20,$21,
    $22
)
ON CONFLICT (cycle_id, ts) DO NOTHING
"""


def _build_row(ev: JarvisEvent, session_id: Optional[str]) -> tuple:
    vt  = ev.valve_timing   or ValveTiming()
    ps  = ev.pressure_spike or PressureSpike()
    be  = ev.bubble_event   or BubbleEvent()
    n   = ev.neutron        or Neutron()
    fl  = ev.flags          or Flags()

    import uuid as _uuid
    sid = _uuid.UUID(session_id) if session_id else None

    return (
        ev.cycle_id,
        ev.timestamp,
        ev.rpm,
        # valve timing
        vt.hall_offset,
        vt.valve_close,
        # pressure spike
        ps.peak_psi,
        ps.rise_time_us,
        ps.fall_time_us,
        ps.width_us,
        ps.slope,
        ps.symmetry,
        ps.energy_index,
        ps.classification,
        # bubble event
        be.collapse_intensity,
        be.collapse_time_us,
        be.morphology_class,
        be.frame_index,
        # neutron
        n.counts,
        n.coincidence,
        # flags
        fl.anomaly,
        fl.notes or None,
        # session
        sid,
    )


# ---------------------------------------------------------------------------
# Ingestion worker (queue + async drain)
# ---------------------------------------------------------------------------

class IngestionWorker:
    def __init__(self):
        self._queue: asyncio.Queue[tuple] = asyncio.Queue(maxsize=QUEUE_MAXSIZE)
        self._pool:  Optional[asyncpg.Pool] = None
        self._running = False
        self._task:   Optional[asyncio.Task] = None
        self._stats_task: Optional[asyncio.Task] = None
        self.rows_inserted_total  = 0
        self.rows_conflict_total  = 0
        self.last_error: Optional[str] = None

    async def start(self):
        log.info("Connecting to TimescaleDB …")
        self._pool = await asyncpg.create_pool(DB_DSN, min_size=2, max_size=10, command_timeout=30)
        log.info("DB pool ready.")
        self._running = True
        self._task = asyncio.create_task(self._drain_loop(), name="drain")
        self._stats_task = asyncio.create_task(self._stats_loop(), name="stats")

    async def stop(self):
        self._running = False
        if self._task:
            await self._task
        if self._stats_task:
            self._stats_task.cancel()
        await self._flush_all()
        if self._pool:
            await self._pool.close()

    def enqueue(self, row: tuple) -> bool:
        """
        Non-blocking.  Returns True if queued, False if queue was full
        (caller must write to overflow file).
        """
        try:
            self._queue.put_nowait(row)
            return True
        except asyncio.QueueFull:
            return False

    async def _drain_loop(self):
        batch: list[tuple] = []
        deadline = time.monotonic() + FLUSH_INTERVAL

        while self._running or not self._queue.empty():
            remaining = deadline - time.monotonic()
            try:
                row = await asyncio.wait_for(
                    self._queue.get(), timeout=max(remaining, 0.001)
                )
                batch.append(row)
                self._queue.task_done()
            except asyncio.TimeoutError:
                pass

            if (len(batch) >= BATCH_SIZE or time.monotonic() >= deadline) and batch:
                await self._flush_batch(batch)
                batch = []
                deadline = time.monotonic() + FLUSH_INTERVAL

        while not self._queue.empty():
            batch.append(self._queue.get_nowait())
            self._queue.task_done()
        if batch:
            await self._flush_batch(batch)

    async def _flush_all(self):
        batch = []
        while not self._queue.empty():
            batch.append(self._queue.get_nowait())
            self._queue.task_done()
        if batch:
            await self._flush_batch(batch)

    async def _flush_batch(self, batch: list[tuple]):
        for attempt in range(1, RETRY_MAX + 1):
            try:
                async with self._pool.acquire() as conn:
                    await conn.executemany(_INSERT_SQL, batch)
                self.rows_inserted_total += len(batch)
                self.last_error = None
                log.debug("Flushed %d rows (attempt %d)", len(batch), attempt)
                return
            except (asyncpg.PostgresConnectionError, OSError) as exc:
                wait = RETRY_BASE_S * (2 ** (attempt - 1))
                self.last_error = str(exc)
                log.warning("DB error attempt %d/%d: %s — retry in %.1fs", attempt, RETRY_MAX, exc, wait)
                await asyncio.sleep(wait)
            except Exception as exc:
                self.last_error = str(exc)
                log.error("Flush error: %s", exc, exc_info=True)
                _write_overflow_rows(batch)
                return

        log.error("Max retries exhausted — %d rows → overflow", len(batch))
        _write_overflow_rows(batch)

    async def _stats_loop(self):
        while self._running:
            await asyncio.sleep(10)
            try:
                async with self._pool.acquire() as conn:
                    await conn.execute(
                        """INSERT INTO ingestion_stats
                           (worker_id, queue_depth, rows_inserted_total,
                            rows_conflicted_total, last_error)
                           VALUES ($1,$2,$3,$4,$5)""",
                        WORKER_ID,
                        self._queue.qsize(),
                        self.rows_inserted_total,
                        self.rows_conflict_total,
                        self.last_error,
                    )
            except Exception as exc:
                log.warning("Stats write failed: %s", exc)


def _write_overflow_rows(batch: list[tuple]):
    """Last-resort: serialize failed rows as JSON lines to disk."""
    with open(OVERFLOW_FILE, "a", encoding="utf-8") as fh:
        for row in batch:
            # Serialize: convert datetime/UUID to strings
            safe = [v.isoformat() if isinstance(v, datetime) else
                    str(v) if hasattr(v, 'hex') else v   # UUID
                    for v in row]
            fh.write(json.dumps(safe) + "\n")
    log.warning("Wrote %d rows to overflow file %s", len(batch), OVERFLOW_FILE)


# ---------------------------------------------------------------------------
# FastAPI app
# ---------------------------------------------------------------------------

_worker = IngestionWorker()


@asynccontextmanager
async def _lifespan(app: FastAPI):
    await _worker.start()
    yield
    await _worker.stop()


app = FastAPI(
    title="Jarvis Ingestion API",
    version="2.0.0",
    description="HTTP ingestion endpoint for Jarvis AI engine cycle events.",
    lifespan=_lifespan,
)


# ------------------------------------
# Auth helper
# ------------------------------------

def _check_api_key(x_api_key: Optional[str]) -> None:
    """If API_KEY env var is set, enforce it. Skip in dev (API_KEY='')."""
    if API_KEY and x_api_key != API_KEY:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing X-Api-Key header.",
        )


# ------------------------------------
# POST /api/jarvis/ingestEvent
# ------------------------------------

@app.post(
    "/api/jarvis/ingestEvent",
    status_code=status.HTTP_202_ACCEPTED,
    summary="Ingest one Jarvis cycle event",
    response_description="Event accepted into ingestion queue",
)
async def ingest_event(
    event: JarvisEvent,
    x_api_key:   Optional[str] = Header(default=None),
    x_session_id: Optional[str] = Header(default=None),
):
    """
    Accepts one Jarvis cycle event (JSON body) and enqueues it for
    async insertion into TimescaleDB.

    - **Idempotent**: re-posting the same `cycle_id` + `timestamp` is safe.
    - **Non-blocking**: returns 202 as soon as the event is queued (< 1 ms).
    - **Backpressure**: if the internal queue is full, returns 503 and Jarvis
      should retry after a brief delay.

    Optional headers:
    - `X-Api-Key`: shared secret (set `API_KEY` env var to enable).
    - `X-Session-Id`: UUID to group events into a logical session.
    """
    _check_api_key(x_api_key)

    row = _build_row(event, x_session_id)
    queued = _worker.enqueue(row)

    if not queued:
        # Queue is full — signal backpressure so Jarvis can retry
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Ingestion queue full. Retry after 100ms.",
            headers={"Retry-After": "0.1"},
        )

    return {
        "status": "accepted",
        "cycle_id": event.cycle_id,
        "queue_depth": _worker._queue.qsize(),
    }


# ------------------------------------
# GET /api/health
# ------------------------------------

@app.get("/api/health", summary="Health / liveness probe")
async def health():
    pool_ok = _worker._pool is not None and not _worker._pool._closed
    return {
        "status": "ok" if pool_ok else "degraded",
        "db_pool": pool_ok,
        "queue_depth": _worker._queue.qsize(),
    }


# ------------------------------------
# GET /api/stats
# ------------------------------------

@app.get("/api/stats", summary="Live ingestion counters")
async def stats(x_api_key: Optional[str] = Header(default=None)):
    _check_api_key(x_api_key)
    return {
        "rows_inserted_total":  _worker.rows_inserted_total,
        "rows_conflict_total":  _worker.rows_conflict_total,
        "queue_depth":          _worker._queue.qsize(),
        "queue_maxsize":        QUEUE_MAXSIZE,
        "last_error":           _worker.last_error,
        "worker_id":            WORKER_ID,
    }


# ------------------------------------
# Global error handler
# ------------------------------------

@app.exception_handler(Exception)
async def _unhandled(request: Request, exc: Exception):
    log.error("Unhandled exception: %s", exc, exc_info=True)
    return JSONResponse(
        status_code=500,
        content={"detail": "Internal server error"},
    )
