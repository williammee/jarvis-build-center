"""
jarvis_ingestion_sqlserver.py
==============================
Real-time ingestion worker: Jarvis → Microsoft SQL Server (Jarvis database).

Architecture
------------
    Jarvis adapter
        │
        └─► ingest_strike(payload: dict)
                │
                ▼
          queue.Queue  ← bounded in-memory queue (QUEUE_MAXSIZE rows)
          overflow → OVERFLOW_FILE (NDJSON) when queue is full
                │
                ▼ (_drain_loop — background thread)
          Batch N rows OR flush every FLUSH_INTERVAL seconds
                │  MERGE statement — dedup on (cycle_id, ts)
                │  Exponential-backoff retry on transient errors
                ▼
          Jarvis.dbo.jarvis_events
                │
                ▼ (every STATS_INTERVAL seconds)
          Jarvis.dbo.ingestion_stats

Reliability guarantees
----------------------
  - Bounded queue prevents memory exhaustion; overflow goes to NDJSON file.
  - Idempotent MERGE on (cycle_id, ts) — safe to retry any batch.
  - Exponential backoff (up to RETRY_MAX attempts) on SQL errors.
  - On clean shutdown (SIGINT/SIGTERM), the drain loop flushes remaining rows.

Environment variables (all optional — defaults shown)
------------------------------------------------------
    DB_CONN_STR   ODBC connection string
    WORKER_ID     identifier written to ingestion_stats  (default: jarvis-worker-1)
    BATCH_SIZE    rows per INSERT batch                  (default: 50)
    FLUSH_INTERVAL seconds — flush even if batch not full (default: 0.2)
    QUEUE_MAXSIZE max in-memory queue depth              (default: 2000)
    OVERFLOW_FILE  path for overflow NDJSON               (default: ./jarvis_overflow.ndjson)
    RETRY_MAX     max retry attempts per batch            (default: 5)
    RETRY_BASE_S  base backoff seconds                    (default: 0.5)
    STATS_INTERVAL seconds between ingestion_stats writes (default: 10)

Dependencies
------------
    pip install pyodbc
    ODBC Driver 17 (or 18) for SQL Server must be installed on the host.
"""
from __future__ import annotations

import json
import logging
import os
import queue
import random
import signal
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyodbc

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
log = logging.getLogger("jarvis.ingestion_sqlserver")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(name)s  %(message)s",
)

# ---------------------------------------------------------------------------
# Configuration  (override via environment variables)
# ---------------------------------------------------------------------------
DB_CONN_STR = os.getenv(
    "DB_CONN_STR",
    # ← PLUG IN YOUR REAL CONNECTION STRING:
    "DRIVER={ODBC Driver 17 for SQL Server};"
    "SERVER=localhost;"
    "DATABASE=Jarvis;"
    "UID=jarvis_user;"
    "PWD=Sandra21;",
)
WORKER_ID       = os.getenv("WORKER_ID",       "jarvis-worker-1")
BATCH_SIZE      = int(os.getenv("BATCH_SIZE",  "50"))
FLUSH_INTERVAL  = float(os.getenv("FLUSH_INTERVAL", "0.2"))   # seconds
QUEUE_MAXSIZE   = int(os.getenv("QUEUE_MAXSIZE", "2000"))
OVERFLOW_FILE   = Path(os.getenv("OVERFLOW_FILE", "./jarvis_overflow.ndjson"))
RETRY_MAX       = int(os.getenv("RETRY_MAX",   "5"))
RETRY_BASE_S    = float(os.getenv("RETRY_BASE_S", "0.5"))
STATS_INTERVAL  = float(os.getenv("STATS_INTERVAL", "10"))     # seconds

# ---------------------------------------------------------------------------
# MERGE statement — idempotent on (cycle_id, ts)
# The WHEN NOT MATCHED clause only inserts; duplicates are silently skipped.
# To extend the schema: add columns to the INSERT column list and ? parameter
# list below. Nullable columns are safe to add at any time.
# ---------------------------------------------------------------------------
_MERGE_SQL = """
MERGE dbo.jarvis_events WITH (HOLDLOCK) AS tgt
USING (VALUES (
    ?,   -- cycle_id
    ?,   -- ts
    ?,   -- rpm
    ?,   -- hall_offset_us
    ?,   -- valve_close_us
    ?,   -- peak_psi
    ?,   -- rise_time_us
    ?,   -- fall_time_us
    ?,   -- width_us
    ?,   -- slope
    ?,   -- symmetry
    ?,   -- energy_index
    ?,   -- spike_classification
    ?,   -- collapse_intensity
    ?,   -- collapse_time_us
    ?,   -- morphology_class
    ?,   -- frame_index
    ?,   -- neutron_counts
    ?,   -- neutron_coincidence
    ?,   -- anomaly
    ?,   -- notes
    ?,   -- session_id
    ?    -- ingested_at
)) AS src (
    cycle_id, ts, rpm,
    hall_offset_us, valve_close_us,
    peak_psi, rise_time_us, fall_time_us, width_us, slope, symmetry,
    energy_index, spike_classification,
    collapse_intensity, collapse_time_us, morphology_class, frame_index,
    neutron_counts, neutron_coincidence,
    anomaly, notes, session_id, ingested_at
)
ON tgt.cycle_id = src.cycle_id AND tgt.ts = src.ts
WHEN NOT MATCHED THEN
    INSERT (
        cycle_id, ts, rpm,
        hall_offset_us, valve_close_us,
        peak_psi, rise_time_us, fall_time_us, width_us, slope, symmetry,
        energy_index, spike_classification,
        collapse_intensity, collapse_time_us, morphology_class, frame_index,
        neutron_counts, neutron_coincidence,
        anomaly, notes, session_id, ingested_at
    )
    VALUES (
        src.cycle_id, src.ts, src.rpm,
        src.hall_offset_us, src.valve_close_us,
        src.peak_psi, src.rise_time_us, src.fall_time_us, src.width_us,
        src.slope, src.symmetry, src.energy_index, src.spike_classification,
        src.collapse_intensity, src.collapse_time_us, src.morphology_class,
        src.frame_index, src.neutron_counts, src.neutron_coincidence,
        src.anomaly, src.notes, src.session_id, src.ingested_at
    );
"""

_STATS_SQL = """
INSERT INTO dbo.ingestion_stats (
    recorded_at, worker_id, queue_depth,
    rows_inserted_total, rows_conflicted_total, last_error, lag_ms
)
VALUES (?, ?, ?, ?, ?, ?, ?);
"""

_ENSURE_SESSION_SQL = """
IF NOT EXISTS (SELECT 1 FROM dbo.sessions WHERE session_id = ?)
BEGIN
    INSERT INTO dbo.sessions (session_id, label, metadata, started_at)
    VALUES (?, ?, ?, SYSUTCDATETIME());
END
"""

# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

class JarvisIngestionWorker:
    """
    Thread-safe ingestion worker.

    Usage:
        worker = JarvisIngestionWorker()
        worker.start()

        # From Jarvis adapter thread(s):
        worker.ingest_strike(payload)

        # On shutdown:
        worker.stop()
    """

    def __init__(self) -> None:
        self._q: queue.Queue[dict] = queue.Queue(maxsize=QUEUE_MAXSIZE)
        self._stop_event = threading.Event()
        self._drain_thread = threading.Thread(
            target=self._drain_loop, name="jarvis-drain", daemon=True
        )
        # Counters (accessed only from drain thread — no lock needed)
        self._rows_inserted: int = 0
        self._rows_conflicted: int = 0
        self._last_error: str | None = None
        self._last_stats_time: float = time.monotonic()
        self._oldest_event_ts: datetime | None = None

    # ------------------------------------------------------------------
    # Public methods
    # ------------------------------------------------------------------

    def start(self) -> None:
        """Start the background drain thread."""
        self._drain_thread.start()
        log.info("Ingestion worker started (worker_id=%s)", WORKER_ID)

    def stop(self) -> None:
        """Signal shutdown and wait for the drain thread to flush remaining rows."""
        log.info("Shutdown requested — flushing remaining events …")
        self._stop_event.set()
        self._drain_thread.join(timeout=30)
        log.info(
            "Worker stopped. inserted=%d  conflicted=%d",
            self._rows_inserted, self._rows_conflicted,
        )

    def ingest_strike(self, payload: dict) -> None:
        """
        Non-blocking call for the Jarvis adapter.

        payload must include at minimum:
            cycle_id (int), ts (ISO-8601 str or datetime), ingested_at (optional)

        All other fields are optional (nullable in the schema).

        ← PLUG IN: call this from your real Jarvis adapter wherever a strike
          finishes processing. Example:
              worker.ingest_strike({
                  "cycle_id": event.cycle_id,
                  "ts": event.timestamp.isoformat(),
                  ... all other fields ...
              })
        """
        payload.setdefault("ingested_at", datetime.now(timezone.utc).isoformat())
        try:
            self._q.put_nowait(payload)
        except queue.Full:
            # Queue overflowed — persist to disk buffer to avoid data loss.
            self._write_overflow(payload)

    # ------------------------------------------------------------------
    # Internal / drain loop
    # ------------------------------------------------------------------

    def _drain_loop(self) -> None:
        conn = self._connect_with_retry()
        last_flush = time.monotonic()

        while not self._stop_event.is_set():
            batch: list[dict] = []

            # Collect up to BATCH_SIZE rows or wait until FLUSH_INTERVAL.
            deadline = last_flush + FLUSH_INTERVAL
            while len(batch) < BATCH_SIZE:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                try:
                    row = self._q.get(timeout=min(remaining, 0.05))
                    batch.append(row)
                    if self._oldest_event_ts is None:
                        self._oldest_event_ts = _parse_ts(row.get("ts"))
                except queue.Empty:
                    break

            if batch:
                self._flush_batch(conn, batch)
                self._oldest_event_ts = None
                last_flush = time.monotonic()

            # Periodic stats write
            if time.monotonic() - self._last_stats_time >= STATS_INTERVAL:
                self._write_stats(conn)
                self._last_stats_time = time.monotonic()

        # ── Final flush on shutdown ──────────────────────────────────────
        remaining_rows: list[dict] = []
        while True:
            try:
                remaining_rows.append(self._q.get_nowait())
            except queue.Empty:
                break
        if remaining_rows:
            self._flush_batch(conn, remaining_rows)

        self._write_stats(conn)
        conn.close()

    def _flush_batch(self, conn: pyodbc.Connection, batch: list[dict]) -> None:
        params = [_row_to_params(r) for r in batch]
        for attempt in range(1, RETRY_MAX + 1):
            try:
                cursor = conn.cursor()
                for p in params:
                    cursor.execute(_MERGE_SQL, p)
                    # rowcount == 1 → inserted; == 0 → duplicate (conflicted)
                    if cursor.rowcount == 0:
                        self._rows_conflicted += 1
                    else:
                        self._rows_inserted += 1
                conn.commit()
                cursor.close()
                log.debug("Flushed batch of %d rows", len(batch))
                self._last_error = None
                return
            except pyodbc.Error as exc:
                self._last_error = str(exc)
                if attempt == RETRY_MAX:
                    log.error(
                        "Batch failed after %d attempts; writing to overflow. Error: %s",
                        RETRY_MAX, exc,
                    )
                    for row in batch:
                        self._write_overflow(row)
                    try:
                        conn.rollback()
                    except Exception:
                        pass
                    return
                wait = RETRY_BASE_S * (2 ** (attempt - 1))
                log.warning(
                    "Transient error (attempt %d/%d), retry in %.1fs: %s",
                    attempt, RETRY_MAX, wait, exc,
                )
                time.sleep(wait)
                # Reconnect if connection was dropped.
                try:
                    conn.close()
                except Exception:
                    pass
                conn = self._connect_with_retry()

    def _write_stats(self, conn: pyodbc.Connection) -> None:
        """
        Append one row to ingestion_stats.

        lag_ms = difference (ms) between now and the timestamp of the oldest
                 event currently sitting in the in-memory queue.
                 Near-zero lag means the worker is keeping up.
        """
        now = datetime.now(timezone.utc)
        lag_ms: float | None = None
        if self._oldest_event_ts:
            lag_ms = (now - self._oldest_event_ts).total_seconds() * 1000.0

        params = (
            now,
            WORKER_ID,
            self._q.qsize(),
            self._rows_inserted,
            self._rows_conflicted,
            self._last_error,
            lag_ms,
        )
        try:
            cursor = conn.cursor()
            cursor.execute(_STATS_SQL, params)
            conn.commit()
            cursor.close()
        except pyodbc.Error as exc:
            log.warning("Failed to write ingestion_stats: %s", exc)

    @staticmethod
    def _connect_with_retry() -> pyodbc.Connection:
        attempt = 0
        while True:
            attempt += 1
            try:
                conn = pyodbc.connect(DB_CONN_STR, autocommit=False, timeout=10)
                log.info("DB connection established (attempt %d)", attempt)
                return conn
            except pyodbc.Error as exc:
                wait = min(RETRY_BASE_S * (2 ** (attempt - 1)), 30)
                log.error("Cannot connect to SQL Server (attempt %d): %s — retry in %.0fs", attempt, exc, wait)
                time.sleep(wait)

    @staticmethod
    def _write_overflow(payload: dict) -> None:
        """Persist a row to the NDJSON overflow file to prevent data loss."""
        try:
            OVERFLOW_FILE.parent.mkdir(parents=True, exist_ok=True)
            with OVERFLOW_FILE.open("a", encoding="utf-8") as f:
                f.write(json.dumps(payload, default=str) + "\n")
            log.warning("Overflow → %s", OVERFLOW_FILE)
        except OSError as exc:
            log.critical("Cannot write overflow file: %s — event DROPPED", exc)


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

def _parse_ts(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    try:
        return datetime.fromisoformat(str(value))
    except ValueError:
        return None


def _row_to_params(r: dict) -> tuple:
    """
    Map a Jarvis payload dict to the ordered MERGE parameter tuple.

    ← EXTEND HERE: if you add new nullable columns to jarvis_events,
      append corresponding entries in _MERGE_SQL and here.
    """
    def _bool(v: Any) -> int | None:
        if v is None:
            return None
        return 1 if v else 0

    return (
        r.get("cycle_id"),
        _parse_ts(r.get("ts")),
        r.get("rpm"),
        r.get("hall_offset_us"),
        r.get("valve_close_us"),
        r.get("peak_psi"),
        r.get("rise_time_us"),
        r.get("fall_time_us"),
        r.get("width_us"),
        r.get("slope"),
        r.get("symmetry"),
        r.get("energy_index"),
        r.get("spike_classification"),
        r.get("collapse_intensity"),
        r.get("collapse_time_us"),
        r.get("morphology_class"),
        r.get("frame_index"),
        r.get("neutron_counts"),
        _bool(r.get("neutron_coincidence")),
        _bool(r.get("anomaly")) or 0,
        r.get("notes"),
        r.get("session_id"),
        _parse_ts(r.get("ingested_at")),
    )


def _ensure_session_exists(session_id: str) -> None:
    """Ensure the target session exists to satisfy FK on jarvis_events.session_id."""
    conn = pyodbc.connect(DB_CONN_STR, autocommit=False, timeout=10)
    try:
        cursor = conn.cursor()
        label = f"sim-session-{session_id[:8]}"
        metadata = '{"source":"jarvis_ingestion_sqlserver"}'
        cursor.execute(_ENSURE_SESSION_SQL, (session_id, session_id, label, metadata))
        conn.commit()
        cursor.close()
        log.info("Session ready in dbo.sessions: %s", session_id)
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Simulator  (mirrors realistic Jarvis output at 5–10 strikes/sec)
# Tune STRIKE_RATE_HZ and RUN_SECONDS from the command line or env vars.
# ---------------------------------------------------------------------------

def _simulate_strikes(worker: JarvisIngestionWorker, session_id: str,
                      rate_hz: float = 7.0, duration_s: float = 60.0) -> int:
    """
    ← REPLACE THIS with your real Jarvis event emitter.
    This function is only for local testing / demonstration.
    """
    interval = 1.0 / rate_hz
    count = 0
    end = time.monotonic() + duration_s

    while time.monotonic() < end:
        ev = _make_fake_event(count, session_id)
        worker.ingest_strike(ev)
        count += 1
        time.sleep(interval)

    return count


def _make_fake_event(seq: int, session_id: str) -> dict:
    """Generate a realistic Jarvis event dict."""
    now = datetime.now(timezone.utc)
    return {
        "cycle_id":             seq,
        "ts":                   now.isoformat(),
        "rpm":                  round(random.uniform(1600, 2000), 1),
        "hall_offset_us":       random.randint(190, 230),
        "valve_close_us":       random.randint(710, 760),
        "peak_psi":             round(random.uniform(90, 200), 2),
        "rise_time_us":         random.randint(10, 30),
        "fall_time_us":         random.randint(15, 35),
        "width_us":             random.randint(35, 55),
        "slope":                round(random.uniform(2.0, 5.0), 3),
        "symmetry":             round(random.uniform(0.7, 1.0), 3),
        "energy_index":         round(random.uniform(8.0, 20.0), 2),
        "spike_classification": random.choices(
            ["normal", "early", "late", "anomalous"],
            weights=[0.82, 0.07, 0.07, 0.04],
        )[0],
        "collapse_intensity":   round(random.uniform(0.1, 1.0), 3),
        "collapse_time_us":     random.randint(5, 15),
        "morphology_class":     random.choice(["A", "B", "C", "D"]),
        "frame_index":          seq * 10 + random.randint(0, 9),
        "neutron_counts":       random.randint(0, 5),
        "neutron_coincidence":  random.random() > 0.8,
        "anomaly":              random.random() < 0.04,
        "notes":                "",
        "session_id":           session_id,
        "ingested_at":          now.isoformat(),
    }


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Jarvis → SQL Server ingestion demo")
    parser.add_argument("--rate",     type=float, default=7.0,  help="Strikes per second")
    parser.add_argument("--duration", type=float, default=60.0, help="Simulation seconds")
    parser.add_argument("--session",  type=str,   default=str(uuid.uuid4()),
                        help="Session UUID (creates a new one if omitted)")
    args = parser.parse_args()

    log.info("Session ID: %s", args.session)

    # Ensure session exists before the first event insert (FK safety).
    _ensure_session_exists(args.session)

    worker = JarvisIngestionWorker()
    worker.start()

    # Graceful shutdown on SIGINT/SIGTERM
    def _shutdown(sig, frame):  # noqa: ANN001
        worker.stop()
        raise SystemExit(0)

    signal.signal(signal.SIGINT,  _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    total = _simulate_strikes(worker, args.session, args.rate, args.duration)
    log.info("Simulation finished. Emitted %d strikes.", total)
    worker.stop()
