"""
test_pipeline_sqlserver.py
===========================
Validates the Jarvis → SQL Server ingestion pipeline.

What it does
------------
1. Creates a unique test session in Jarvis.dbo.sessions.
2. Runs the ingestion worker and simulator for --duration seconds.
3. Compares emitted strikes vs rows in jarvis_events for the session.
4. Checks for duplicate (cycle_id, ts) pairs.
5. Measures average and p95 ingestion latency (ingested_at - ts).
6. Validates ingestion_stats health metrics.
7. Prints a pass/fail summary.

Usage
-----
    python test_pipeline_sqlserver.py --duration 120 --rate 8
    python test_pipeline_sqlserver.py --duration 600 --rate 10 --batch-size 100

Dependencies
------------
    pip install pyodbc
"""
from __future__ import annotations

import argparse
import logging
import os
import statistics
import time
import uuid
from datetime import datetime, timezone

import pyodbc

# Reuse connection string and worker from the main ingestion module.
from jarvis_ingestion_sqlserver import (
    DB_CONN_STR,
    JarvisIngestionWorker,
    WORKER_ID,
    _make_fake_event,
    _simulate_strikes,
)

log = logging.getLogger("jarvis.test")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(name)s  %(message)s",
)


def create_test_session(conn: pyodbc.Connection) -> str:
    """Insert a new test session and return its session_id string."""
    sid = str(uuid.uuid4())
    label = f"test-run-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}"
    cursor = conn.cursor()
    cursor.execute(
        "INSERT INTO dbo.sessions (session_id, label, metadata) VALUES (?, ?, ?)",
        (sid, label, '{"source":"test_pipeline_sqlserver"}'),
    )
    conn.commit()
    cursor.close()
    log.info("Test session created: %s  (%s)", sid, label)
    return sid


def count_rows(conn: pyodbc.Connection, session_id: str) -> int:
    cursor = conn.cursor()
    cursor.execute(
        "SELECT COUNT(*) FROM dbo.jarvis_events WHERE session_id = ?",
        (session_id,),
    )
    result = cursor.fetchone()[0]
    cursor.close()
    return result


def check_duplicates(conn: pyodbc.Connection, session_id: str) -> int:
    """Return number of duplicate (cycle_id, ts) pairs for this session."""
    cursor = conn.cursor()
    cursor.execute(
        """
        SELECT COUNT(*) AS dup_count
        FROM (
            SELECT cycle_id, ts, COUNT(*) AS n
            FROM dbo.jarvis_events
            WHERE session_id = ?
            GROUP BY cycle_id, ts
            HAVING COUNT(*) > 1
        ) t
        """,
        (session_id,),
    )
    result = cursor.fetchone()[0]
    cursor.close()
    return result


def measure_latency(conn: pyodbc.Connection, session_id: str) -> tuple[float, float]:
    """
    Return (avg_latency_ms, p95_latency_ms).
    Latency = DATEDIFF(ms, ts, ingested_at) per row.
    """
    cursor = conn.cursor()
    cursor.execute(
        """
        SELECT DATEDIFF(millisecond, ts, ingested_at) AS lat_ms
        FROM dbo.jarvis_events
        WHERE session_id = ?
        ORDER BY ts DESC
        """,
        (session_id,),
    )
    rows = [r[0] for r in cursor.fetchall() if r[0] is not None]
    cursor.close()
    if not rows:
        return 0.0, 0.0
    avg = statistics.mean(rows)
    p95 = sorted(rows)[int(len(rows) * 0.95)]
    return round(avg, 1), round(p95, 1)


def inspect_ingestion_stats(conn: pyodbc.Connection, since: datetime) -> dict:
    """Fetch the most recent ingestion_stats row for our WORKER_ID."""
    cursor = conn.cursor()
    cursor.execute(
        """
        SELECT TOP (1)
            queue_depth, rows_inserted_total, rows_conflicted_total,
            last_error, lag_ms
        FROM dbo.ingestion_stats
        WHERE worker_id = ? AND recorded_at >= ?
        ORDER BY recorded_at DESC
        """,
        (WORKER_ID, since),
    )
    row = cursor.fetchone()
    cursor.close()
    if row is None:
        return {}
    return {
        "queue_depth":             row[0],
        "rows_inserted_total":     row[1],
        "rows_conflicted_total":   row[2],
        "last_error":              row[3],
        "lag_ms":                  row[4],
    }


def run_test(duration: float, rate: float) -> None:
    log.info("Connecting to SQL Server …")
    conn = pyodbc.connect(DB_CONN_STR, autocommit=False, timeout=15)

    session_id = create_test_session(conn)
    test_start = datetime.now(timezone.utc)

    # Start worker
    worker = JarvisIngestionWorker()
    worker.start()

    log.info("Simulating %.0f strikes/sec for %.0f seconds …", rate, duration)
    emitted = _simulate_strikes(worker, session_id, rate_hz=rate, duration_s=duration)
    log.info("Simulation done. Emitted: %d", emitted)

    # Allow drain thread to flush residual rows
    log.info("Stopping worker and flushing …")
    worker.stop()

    # Give SQL Server a moment to commit the last batch
    time.sleep(2)

    # ── Validation queries ─────────────────────────────────────────────

    ingested = count_rows(conn, session_id)
    duplicates = check_duplicates(conn, session_id)
    avg_lat, p95_lat = measure_latency(conn, session_id)
    stats = inspect_ingestion_stats(conn, test_start)

    conn.close()

    # ── Results ───────────────────────────────────────────────────────

    print("\n" + "=" * 60)
    print("  JARVIS INGESTION PIPELINE — TEST RESULTS")
    print("=" * 60)
    print(f"  Session ID         : {session_id}")
    print(f"  Duration           : {duration:.0f}s @ {rate:.0f} strikes/sec")
    print(f"  Emitted            : {emitted}")
    print(f"  Ingested           : {ingested}")
    print(f"  Lost               : {emitted - ingested}  (emitted - ingested)")
    print(f"  Duplicates         : {duplicates}")
    print(f"  Avg latency        : {avg_lat} ms")
    print(f"  P95 latency        : {p95_lat} ms")
    print()
    print("  ingestion_stats (last row for worker):")
    for k, v in stats.items():
        print(f"    {k:<30}: {v}")
    print("=" * 60)

    # ── Pass / Fail ───────────────────────────────────────────────────
    passed = True
    if ingested < emitted:
        log.error("FAIL: %d rows missing", emitted - ingested)
        passed = False
    if duplicates > 0:
        log.error("FAIL: %d duplicate (cycle_id, ts) pairs found", duplicates)
        passed = False
    if p95_lat > 5000:
        log.warning("WARN: P95 latency %.0f ms is above 5s threshold", p95_lat)
    if stats.get("last_error"):
        log.warning("WARN: last recorded error in ingestion_stats: %s", stats["last_error"])

    if passed:
        print("\n  ✓  PASS — no data loss, no duplicates detected\n")
    else:
        print("\n  ✗  FAIL — see errors above\n")


# ---------------------------------------------------------------------------
# T-SQL queries you can run manually in SSMS to inspect this test session
# (substitute your session_id for @TestSessionId)
# ---------------------------------------------------------------------------
MANUAL_TSQL = """
-- Declare for easy copy-paste into SSMS:
DECLARE @TestSessionId UNIQUEIDENTIFIER = '<paste session_id here>';

-- 1. Total row count for the session
SELECT COUNT(*) AS total_rows
FROM Jarvis.dbo.jarvis_events
WHERE session_id = @TestSessionId;

-- 2. Last 100 strikes ordered by time
SELECT TOP (100)
    ts, cycle_id, peak_psi, morphology_class, anomaly
FROM Jarvis.dbo.jarvis_events
WHERE session_id = @TestSessionId
ORDER BY ts DESC;

-- 3. Ingestion latency statistics
SELECT
    AVG(DATEDIFF(millisecond, ts, ingested_at))  AS avg_latency_ms,
    MAX(DATEDIFF(millisecond, ts, ingested_at))  AS max_latency_ms,
    PERCENTILE_CONT(0.95) WITHIN GROUP
        (ORDER BY DATEDIFF(millisecond, ts, ingested_at))
        OVER ()                                   AS p95_latency_ms
FROM Jarvis.dbo.jarvis_events
WHERE session_id = @TestSessionId;

-- 4. Duplicate check (should return 0 rows)
SELECT cycle_id, ts, COUNT(*) AS n
FROM Jarvis.dbo.jarvis_events
WHERE session_id = @TestSessionId
GROUP BY cycle_id, ts
HAVING COUNT(*) > 1;

-- 5. Verify index usage on anomaly + time query
SET STATISTICS IO ON;
SET STATISTICS TIME ON;
SELECT TOP (1000)
    ts, cycle_id, peak_psi, morphology_class
FROM Jarvis.dbo.jarvis_events
WHERE session_id = @TestSessionId
  AND anomaly = 1
ORDER BY ts DESC;
SET STATISTICS IO OFF;
SET STATISTICS TIME OFF;

-- 6. ingestion_stats health over the test window
SELECT
    recorded_at, queue_depth,
    rows_inserted_total, rows_conflicted_total,
    last_error, lag_ms
FROM Jarvis.dbo.ingestion_stats
WHERE worker_id = 'jarvis-worker-1'
ORDER BY recorded_at DESC;
"""


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Jarvis SQL Server pipeline test")
    parser.add_argument("--duration",   type=float, default=60.0,
                        help="Simulation duration in seconds (default: 60)")
    parser.add_argument("--rate",       type=float, default=7.0,
                        help="Strikes per second (default: 7.0)")
    args = parser.parse_args()

    print(MANUAL_TSQL)
    run_test(args.duration, args.rate)
