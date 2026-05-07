"""
jarvis_ingestion.py
===================
Standalone async ingestion worker — direct DB path (no HTTP).

Use this if Jarvis and the DB are co-located and you don't need the HTTP API.
For production deployments where Jarvis POSTs over the network, use api_server.py.

Architecture:
    Jarvis adapter  ──► ingest_event(payload)
                            │
                            ▼
                      asyncio.Queue  (bounded, QUEUE_MAXSIZE rows)
                            │  overflow → OVERFLOW_FILE (NDJSON) when full
                            ▼
                      _drain_loop()  batches BATCH_SIZE rows or FLUSH_INTERVAL s
                            │  asyncpg executemany() with exponential retry
                            ▼
                      jarvis_events hypertable (TimescaleDB)

Dependencies:
    pip install asyncpg prometheus_client

Environment variables:
    DB_DSN, WORKER_ID, BATCH_SIZE, FLUSH_INTERVAL, QUEUE_MAXSIZE,
    OVERFLOW_FILE, RETRY_MAX, RETRY_BASE_S
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import random
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import asyncpg

try:
    from prometheus_client import Counter, Gauge, Histogram, start_http_server
    _PROM_ENABLED = True
except ImportError:
    _PROM_ENABLED = False

log = logging.getLogger("jarvis.ingestion")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(name)s  %(message)s",
)

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

DB_DSN          = os.getenv("DB_DSN",          "postgresql://jarvis:jarvis@localhost:5432/jarvis_db")
WORKER_ID       = os.getenv("WORKER_ID",        "jarvis-worker-1")
BATCH_SIZE      = int(os.getenv("BATCH_SIZE",   "100"))
FLUSH_INTERVAL  = float(os.getenv("FLUSH_INTERVAL", "0.1"))   # seconds
QUEUE_MAXSIZE   = int(os.getenv("QUEUE_MAXSIZE","5000"))
OVERFLOW_FILE   = Path(os.getenv("OVERFLOW_FILE", "/tmp/jarvis_overflow.ndjson"))
RETRY_MAX       = int(os.getenv("RETRY_MAX",    "5"))
RETRY_BASE_S    = float(os.getenv("RETRY_BASE_S","0.5"))

# ---------------------------------------------------------------------------
# Payload dataclass  (mirrors the Jarvis POST body exactly)
# ---------------------------------------------------------------------------

@dataclass
class JarvisEventPayload:
    """
    Fields map 1-to-1 with the Jarvis POST /api/jarvis/ingestEvent JSON.

    ← PLUG IN YOUR REAL JARVIS ADAPTER: populate this from whatever
       serialisation Jarvis already uses (dict, protobuf, C struct, etc.)
       and call  await worker.ingest_event(payload).
    """
    cycle_id:            int
    timestamp:           datetime        # tz-aware UTC

    # Engine
    rpm:                 Optional[float] = None

    # valve_timing block
    hall_offset_us:      Optional[int]   = None
    valve_close_us:      Optional[int]   = None

    # pressure_spike block
    peak_psi:            Optional[float] = None
    rise_time_us:        Optional[int]   = None
    fall_time_us:        Optional[int]   = None
    width_us:            Optional[int]   = None
    slope:               Optional[float] = None
    symmetry:            Optional[float] = None
    energy_index:        Optional[float] = None
    spike_classification: Optional[str]  = None    # "normal" | "early" | "late" …

    # bubble_event block
    collapse_intensity:  Optional[float] = None
    collapse_time_us:    Optional[int]   = None
    morphology_class:    Optional[str]   = None    # "A" | "B" | "C" …
    frame_index:         Optional[int]   = None

    # neutron block
    neutron_counts:      Optional[int]   = None
    neutron_coincidence: Optional[bool]  = None

    # flags block
    anomaly:             bool            = False
    notes:               Optional[str]   = None

    # optional grouping
    session_id:          Optional[str]   = None


# ---------------------------------------------------------------------------
# Prometheus (no-ops when library not installed)
# ---------------------------------------------------------------------------

def _make_metrics():
    if not _PROM_ENABLED:
        class _Noop:
            def inc(self, *a, **k): pass
            def set(self, *a, **k): pass
            def observe(self, *a, **k): pass
        n = _Noop()
        return n, n, n, n
    ri = Counter("jarvis_rows_inserted_total",  "Rows successfully inserted")
    rc = Counter("jarvis_rows_conflict_total",  "Rows skipped (duplicate)")
    qd = Gauge(  "jarvis_queue_depth",          "In-memory queue depth")
    lat = Histogram("jarvis_ingest_latency_ms", "Latency event→DB (ms)",
                    buckets=[1, 5, 10, 25, 50, 100, 250, 500, 1000])
    return ri, rc, qd, lat

_rows_inserted, _rows_conflict, _queue_depth, _ingest_latency = _make_metrics()

# ---------------------------------------------------------------------------
# Overflow helpers
# ---------------------------------------------------------------------------

def _write_overflow(payload: JarvisEventPayload) -> None:
    d = payload.__dict__.copy()
    d["timestamp"] = payload.timestamp.isoformat()
    with open(OVERFLOW_FILE, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(d) + "\n")
    log.warning("Queue full — wrote cycle %d to overflow file", payload.cycle_id)


async def replay_overflow(worker: "IngestionWorker") -> int:
    """Replay NDJSON overflow file at startup. Returns rows replayed."""
    if not OVERFLOW_FILE.exists():
        return 0
    tmp = OVERFLOW_FILE.with_suffix(".tmp")
    OVERFLOW_FILE.rename(tmp)
    replayed = 0
    with open(tmp, "r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            d = json.loads(line)
            d["timestamp"] = datetime.fromisoformat(d["timestamp"])
            await worker.ingest_event(JarvisEventPayload(**d))
            replayed += 1
    tmp.unlink(missing_ok=True)
    log.info("Replayed %d events from overflow file", replayed)
    return replayed

# ---------------------------------------------------------------------------
# INSERT SQL (idempotent — ON CONFLICT (cycle_id, ts) DO NOTHING)
# ---------------------------------------------------------------------------

_INSERT_SQL = """
INSERT INTO jarvis_events (
    cycle_id, ts, rpm,
    hall_offset_us, valve_close_us,
    peak_psi, rise_time_us, fall_time_us, width_us,
    slope, symmetry, energy_index, spike_classification,
    collapse_intensity, collapse_time_us, morphology_class, frame_index,
    neutron_counts, neutron_coincidence,
    anomaly, notes, session_id
) VALUES (
    $1,$2,$3,
    $4,$5,
    $6,$7,$8,$9,
    $10,$11,$12,$13,
    $14,$15,$16,$17,
    $18,$19,
    $20,$21,$22
)
ON CONFLICT (cycle_id, ts) DO NOTHING
"""


def _row(p: JarvisEventPayload) -> tuple:
    import uuid as _uuid
    sid = _uuid.UUID(p.session_id) if p.session_id else None
    return (
        p.cycle_id, p.timestamp, p.rpm,
        p.hall_offset_us, p.valve_close_us,
        p.peak_psi, p.rise_time_us, p.fall_time_us, p.width_us,
        p.slope, p.symmetry, p.energy_index, p.spike_classification,
        p.collapse_intensity, p.collapse_time_us, p.morphology_class, p.frame_index,
        p.neutron_counts, p.neutron_coincidence,
        p.anomaly, p.notes, sid,
    )

# ---------------------------------------------------------------------------
# Ingestion worker
# ---------------------------------------------------------------------------

class IngestionWorker:
    def __init__(self) -> None:
        self._queue: asyncio.Queue[JarvisEventPayload] = asyncio.Queue(maxsize=QUEUE_MAXSIZE)
        self._pool:  Optional[asyncpg.Pool] = None
        self._running = False
        self._task:   Optional[asyncio.Task] = None
        self._stats_task: Optional[asyncio.Task] = None
        self._rows_inserted_total = 0
        self._rows_conflict_total = 0

    async def start(self) -> None:
        log.info("Connecting to TimescaleDB …")
        self._pool = await asyncpg.create_pool(
            DB_DSN, min_size=2, max_size=10, command_timeout=30,
        )
        log.info("Pool ready.")
        self._running = True
        await replay_overflow(self)
        self._task = asyncio.create_task(self._drain_loop(), name="drain")
        self._stats_task = asyncio.create_task(self._stats_loop(), name="stats")
        if _PROM_ENABLED:
            start_http_server(9100)
            log.info("Prometheus on :9100")

    async def stop(self) -> None:
        log.info("Stopping …")
        self._running = False
        if self._task:
            await self._task
        if self._stats_task:
            self._stats_task.cancel()
        await self._flush_all()
        if self._pool:
            await self._pool.close()
        log.info("Done. inserted=%d conflicts=%d",
                 self._rows_inserted_total, self._rows_conflict_total)

    async def ingest_event(self, payload: JarvisEventPayload) -> None:
        """
        Non-blocking enqueue.
        ← THIS IS THE SINGLE CALL SITE FOR THE JARVIS ADAPTER.
        For synchronous callers (C extension, thread):
            asyncio.run_coroutine_threadsafe(worker.ingest_event(p), loop)
        """
        try:
            self._queue.put_nowait(payload)
        except asyncio.QueueFull:
            _write_overflow(payload)

    async def _drain_loop(self) -> None:
        batch: list[JarvisEventPayload] = []
        deadline = time.monotonic() + FLUSH_INTERVAL

        while self._running or not self._queue.empty():
            remaining = deadline - time.monotonic()
            try:
                payload = await asyncio.wait_for(
                    self._queue.get(), timeout=max(remaining, 0.001)
                )
                batch.append(payload)
                self._queue.task_done()
            except asyncio.TimeoutError:
                pass

            if (len(batch) >= BATCH_SIZE or time.monotonic() >= deadline) and batch:
                await self._flush_batch(batch)
                batch = []
                deadline = time.monotonic() + FLUSH_INTERVAL

            _queue_depth.set(self._queue.qsize())

        while not self._queue.empty():
            batch.append(self._queue.get_nowait())
            self._queue.task_done()
        if batch:
            await self._flush_batch(batch)

    async def _flush_all(self) -> None:
        batch = []
        while not self._queue.empty():
            batch.append(self._queue.get_nowait())
            self._queue.task_done()
        if batch:
            await self._flush_batch(batch)

    async def _flush_batch(self, batch: list[JarvisEventPayload]) -> None:
        rows = [_row(p) for p in batch]
        wall_now = datetime.now(timezone.utc)

        for attempt in range(1, RETRY_MAX + 1):
            try:
                async with self._pool.acquire() as conn:
                    await conn.executemany(_INSERT_SQL, rows)
                self._rows_inserted_total += len(rows)
                _rows_inserted.inc(len(rows))
                for p in batch:
                    lag = (wall_now - p.timestamp).total_seconds() * 1000
                    _ingest_latency.observe(lag)
                log.debug("Flushed %d rows (attempt %d)", len(rows), attempt)
                return
            except (asyncpg.PostgresConnectionError, OSError) as exc:
                wait = RETRY_BASE_S * (2 ** (attempt - 1))
                log.warning("DB error attempt %d/%d: %s — retry %.1fs", attempt, RETRY_MAX, exc, wait)
                await asyncio.sleep(wait)
            except Exception as exc:
                log.error("Unrecoverable flush error: %s", exc, exc_info=True)
                for p in batch:
                    _write_overflow(p)
                return

        log.error("Max retries — sending %d rows to overflow", len(rows))
        for p in batch:
            _write_overflow(p)

    async def _stats_loop(self) -> None:
        while self._running:
            await asyncio.sleep(10)
            try:
                lag_ms = None
                if not self._queue.empty():
                    oldest: JarvisEventPayload = self._queue._queue[0]  # type: ignore
                    lag_ms = (datetime.now(timezone.utc) - oldest.timestamp).total_seconds() * 1000
                async with self._pool.acquire() as conn:
                    await conn.execute(
                        """INSERT INTO ingestion_stats
                           (worker_id, queue_depth, rows_inserted_total,
                            rows_conflicted_total, lag_ms)
                           VALUES ($1,$2,$3,$4,$5)""",
                        WORKER_ID, self._queue.qsize(),
                        self._rows_inserted_total, self._rows_conflict_total, lag_ms,
                    )
            except Exception as exc:
                log.warning("Stats write failed: %s", exc)


# ---------------------------------------------------------------------------
# Jarvis simulator  (replace with real adapter)
# ---------------------------------------------------------------------------

async def _jarvis_simulator(worker: IngestionWorker, duration_s: float = 60.0) -> int:
    """
    Simulates Jarvis at 5–10 Hz with occasional burst to 25 Hz.
    ← REPLACE WITH THE REAL JARVIS OUTPUT ADAPTER.
    """
    t_end    = time.monotonic() + duration_s
    emitted  = 0
    cycle_id = 100_000

    while time.monotonic() < t_end:
        rate  = random.choices([7.5, 25.0], weights=[0.95, 0.05])[0]
        delay = 1.0 / rate

        payload = JarvisEventPayload(
            cycle_id  = cycle_id,
            timestamp = datetime.now(timezone.utc),
            rpm       = round(random.uniform(30.0, 60.0), 2),
            # valve_timing
            hall_offset_us = random.randint(2800, 3500),
            valve_close_us = random.randint(1400, 1900),
            # pressure_spike
            peak_psi            = round(random.uniform(80.0, 300.0), 2),
            rise_time_us        = random.randint(60, 200),
            fall_time_us        = random.randint(80, 250),
            width_us            = random.randint(140, 450),
            slope               = round(random.uniform(0.5, 3.0), 3),
            symmetry            = round(random.uniform(0.6, 1.0), 3),
            energy_index        = round(random.uniform(0.3, 1.2), 3),
            spike_classification= random.choices(
                ["normal", "early", "late", "anomalous"],
                weights=[0.80, 0.07, 0.07, 0.06]
            )[0],
            # bubble_event
            collapse_intensity  = round(random.uniform(0.1, 1.0), 3),
            collapse_time_us    = random.randint(200, 600),
            morphology_class    = random.choice(["A", "B", "C", "D"]),
            frame_index         = random.randint(5000, 15000),
            # neutron
            neutron_counts      = random.randint(0, 8),
            neutron_coincidence = random.random() > 0.7,
            # flags
            anomaly = random.random() < 0.04,
            notes   = None,
        )

        await worker.ingest_event(payload)
        emitted  += 1
        cycle_id += 1
        await asyncio.sleep(delay)

    log.info("Simulator done. Emitted %d events.", emitted)
    return emitted


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

async def main() -> None:
    worker = IngestionWorker()
    await worker.start()
    try:
        emitted = await _jarvis_simulator(worker, duration_s=60.0)
    finally:
        await worker.stop()
    log.info("Emitted=%d  Inserted=%d", emitted, worker._rows_inserted_total)


if __name__ == "__main__":
    asyncio.run(main())
