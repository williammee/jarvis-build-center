"""
test_pipeline.py
================
Validation test for the Jarvis → TimescaleDB ingestion pipeline.

Tests BOTH paths:
  A) Direct DB worker  (jarvis_ingestion.py)
  B) HTTP endpoint     (api_server.py via httpx)

Usage:
    # Test direct-DB worker (default)
    python test_pipeline.py --duration 60

    # Test HTTP API (requires api_server to be running)
    python test_pipeline.py --duration 60 --mode http --api-url http://localhost:8080

Dependencies:
    pip install asyncpg httpx
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import random
import statistics
import time
import uuid
from datetime import datetime, timezone

import asyncpg

log = logging.getLogger("test_pipeline")
logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s  %(levelname)-8s  %(message)s")

# ---------------------------------------------------------------------------
# Shared: build a realistic Jarvis event dict
# ---------------------------------------------------------------------------

def _make_event(cycle_id: int, session_id: str) -> dict:
    return {
        "cycle_id":  cycle_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "rpm":       round(random.uniform(30.0, 60.0), 2),
        "valve_timing": {
            "hall_offset": random.randint(2800, 3500),
            "valve_close": random.randint(1400, 1900),
        },
        "pressure_spike": {
            "peak_psi":      round(random.uniform(80.0, 300.0), 2),
            "rise_time_us":  random.randint(60, 200),
            "fall_time_us":  random.randint(80, 250),
            "width_us":      random.randint(140, 450),
            "slope":         round(random.uniform(0.5, 3.0), 3),
            "symmetry":      round(random.uniform(0.6, 1.0), 3),
            "energy_index":  round(random.uniform(0.3, 1.2), 3),
            "classification": random.choices(
                ["normal", "early", "late", "anomalous"],
                weights=[0.80, 0.07, 0.07, 0.06]
            )[0],
        },
        "bubble_event": {
            "collapse_intensity": round(random.uniform(0.1, 1.0), 3),
            "collapse_time_us":   random.randint(200, 600),
            "morphology_class":   random.choice(["A", "B", "C", "D"]),
            "frame_index":        random.randint(5000, 15000),
        },
        "neutron": {
            "counts":      random.randint(0, 8),
            "coincidence": random.random() > 0.7,
        },
        "flags": {
            "anomaly": random.random() < 0.04,
            "notes":   "",
        },
        # session_id passed out-of-band in HTTP header; stored separately for direct test
        "_session_id": session_id,
    }


# ---------------------------------------------------------------------------
# Mode A: direct worker
# ---------------------------------------------------------------------------

async def _test_direct_worker(dsn: str, duration_s: float) -> tuple[int, str]:
    """Returns (emitted_count, session_id)."""
    from jarvis_ingestion import IngestionWorker, JarvisEventPayload

    session_id = str(uuid.uuid4())
    worker = IngestionWorker()
    await worker.start()

    emitted  = 0
    cycle_id = 200_000
    t_end    = time.monotonic() + duration_s

    while time.monotonic() < t_end:
        rate  = random.choices([7.5, 25.0], weights=[0.95, 0.05])[0]
        ev    = _make_event(cycle_id, session_id)
        ps    = ev["pressure_spike"]
        be    = ev["bubble_event"]
        vt    = ev["valve_timing"]
        n     = ev["neutron"]
        fl    = ev["flags"]

        payload = JarvisEventPayload(
            cycle_id             = cycle_id,
            timestamp            = datetime.fromisoformat(ev["timestamp"]),
            rpm                  = ev["rpm"],
            hall_offset_us       = vt["hall_offset"],
            valve_close_us       = vt["valve_close"],
            peak_psi             = ps["peak_psi"],
            rise_time_us         = ps["rise_time_us"],
            fall_time_us         = ps["fall_time_us"],
            width_us             = ps["width_us"],
            slope                = ps["slope"],
            symmetry             = ps["symmetry"],
            energy_index         = ps["energy_index"],
            spike_classification = ps["classification"],
            collapse_intensity   = be["collapse_intensity"],
            collapse_time_us     = be["collapse_time_us"],
            morphology_class     = be["morphology_class"],
            frame_index          = be["frame_index"],
            neutron_counts       = n["counts"],
            neutron_coincidence  = n["coincidence"],
            anomaly              = fl["anomaly"],
            notes                = fl["notes"] or None,
            session_id           = session_id,
        )
        await worker.ingest_event(payload)
        emitted  += 1
        cycle_id += 1
        await asyncio.sleep(1.0 / rate)

    await asyncio.sleep(1.5)   # final flush
    await worker.stop()
    log.info("Direct worker: emitted=%d inserted=%d", emitted, worker._rows_inserted_total)
    return emitted, session_id


# ---------------------------------------------------------------------------
# Mode B: HTTP POST
# ---------------------------------------------------------------------------

async def _test_http(api_url: str, duration_s: float) -> tuple[int, str]:
    """Returns (emitted_count, session_id)."""
    try:
        import httpx
    except ImportError:
        raise SystemExit("httpx required for --mode http:  pip install httpx")

    session_id = str(uuid.uuid4())
    emitted  = 0
    cycle_id = 300_000
    t_end    = time.monotonic() + duration_s

    async with httpx.AsyncClient(base_url=api_url, timeout=5.0) as client:
        while time.monotonic() < t_end:
            rate = random.choices([7.5, 25.0], weights=[0.95, 0.05])[0]
            ev   = _make_event(cycle_id, session_id)
            del ev["_session_id"]

            resp = await client.post(
                "/api/jarvis/ingestEvent",
                json=ev,
                headers={"X-Session-Id": session_id},
            )
            if resp.status_code == 202:
                emitted += 1
            elif resp.status_code == 503:
                log.warning("Backpressure — queue full, retrying cycle %d", cycle_id)
                await asyncio.sleep(0.1)
                continue   # retry same cycle; don't increment cycle_id
            else:
                log.error("Unexpected status %d for cycle %d: %s",
                          resp.status_code, cycle_id, resp.text)

            cycle_id += 1
            await asyncio.sleep(1.0 / rate)

    await asyncio.sleep(1.5)   # allow server to flush
    log.info("HTTP mode: emitted=%d", emitted)
    return emitted, session_id


# ---------------------------------------------------------------------------
# Validation queries
# ---------------------------------------------------------------------------

async def _validate(dsn: str, emitted: int, session_id: str) -> None:
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=3)
    sid  = uuid.UUID(session_id)

    try:
        async with pool.acquire() as conn:

            # 1. Row count
            row = await conn.fetchrow(
                "SELECT COUNT(*) AS cnt FROM jarvis_events WHERE session_id=$1", sid
            )
            ingested = row["cnt"]
            loss     = emitted - ingested
            loss_pct = (loss / emitted * 100) if emitted else 0

            print(f"\n{'='*60}")
            print(f"  Emitted  : {emitted}")
            print(f"  Ingested : {ingested}")
            print(f"  Loss     : {loss}  ({loss_pct:.2f}%)")
            print(f"  {'✓ PASS — no data loss' if loss == 0 else '✗ FAIL — data loss detected'}")

            # 2. Duplicate check
            dupe = await conn.fetchrow(
                """SELECT COUNT(*) AS dupes FROM (
                       SELECT cycle_id, COUNT(*) c FROM jarvis_events
                       WHERE session_id=$1 GROUP BY cycle_id HAVING COUNT(*)>1
                   ) t""", sid
            )
            print(f"\n  Duplicates : {dupe['dupes']}")
            print(f"  {'✓ PASS — no duplicates' if dupe['dupes'] == 0 else '✗ FAIL — duplicates found'}")

            # 3. Ingestion latency
            lats = await conn.fetch(
                """SELECT EXTRACT(EPOCH FROM (ingested_at - ts))*1000 AS lag_ms
                   FROM jarvis_events WHERE session_id=$1 ORDER BY ts""", sid
            )
            lags = [r["lag_ms"] for r in lats if r["lag_ms"] is not None]
            if lags:
                avg_l = statistics.mean(lags)
                p95_l = sorted(lags)[int(len(lags) * 0.95)]
                print(f"\n  Ingest latency (event ts → DB ingested_at):")
                print(f"    avg : {avg_l:.1f} ms")
                print(f"    p95 : {p95_l:.1f} ms")
                print(f"    max : {max(lags):.1f} ms")

            # 4. Spike classification distribution
            classes = await conn.fetch(
                """SELECT spike_classification, COUNT(*) AS n,
                          ROUND(COUNT(*)*100.0/SUM(COUNT(*)) OVER(),2) AS pct
                   FROM jarvis_events WHERE session_id=$1
                   GROUP BY spike_classification ORDER BY n DESC""", sid
            )
            print(f"\n  Spike classification distribution:")
            for r in classes:
                print(f"    {r['spike_classification']:<12} {r['n']:>5} rows  ({r['pct']}%)")

            # 5. Morphology distribution
            morphs = await conn.fetch(
                """SELECT morphology_class, COUNT(*) AS n
                   FROM jarvis_events WHERE session_id=$1
                   GROUP BY morphology_class ORDER BY n DESC""", sid
            )
            print(f"\n  Bubble morphology distribution:")
            for r in morphs:
                print(f"    {r['morphology_class']:<6} {r['n']:>5} rows")

            # 6. Neutron stats
            nrow = await conn.fetchrow(
                """SELECT SUM(neutron_counts) AS total,
                          AVG(neutron_counts) AS avg,
                          SUM(neutron_coincidence::int) AS coincidences
                   FROM jarvis_events WHERE session_id=$1""", sid
            )
            print(f"\n  Neutron:  total counts={nrow['total']}  "
                  f"avg/cycle={nrow['avg']:.2f}  coincidences={nrow['coincidences']}")

            # 7. EXPLAIN ANALYZE — index usage checks
            print(f"\n  {'='*58}")
            print("  Index usage (EXPLAIN ANALYZE snippets):")

            for label, sql in [
                ("Time-range scan",
                 "SELECT * FROM jarvis_events WHERE ts > NOW()-INTERVAL '10 minutes' "
                 "ORDER BY ts DESC LIMIT 100"),
                ("Spike classification + time",
                 "SELECT * FROM jarvis_events WHERE spike_classification='normal' "
                 "AND ts > NOW()-INTERVAL '10 minutes' ORDER BY ts DESC LIMIT 100"),
                ("Anomaly filter",
                 "SELECT * FROM jarvis_events WHERE anomaly=TRUE "
                 "ORDER BY ts DESC LIMIT 50"),
            ]:
                rows = await conn.fetch(f"EXPLAIN ANALYZE {sql}")
                plan_lines = "\n".join(r[0] for r in rows).splitlines()[:5]
                print(f"\n  [{label}]")
                for ln in plan_lines:
                    print(f"    {ln}")

    finally:
        await pool.close()
        print(f"\n{'='*60}\n")


# ---------------------------------------------------------------------------
# Diagnostic SQL (printed as reference)
# ---------------------------------------------------------------------------

DIAGNOSTIC_SQL = """
-- ============================================================
-- Standalone diagnostic queries  (psql / pgAdmin / DBeaver)
-- ============================================================

-- 1. Total row count
SELECT COUNT(*) FROM jarvis_events;

-- 2. Recent 20 events
SELECT ts, cycle_id, rpm, peak_psi, spike_classification,
       morphology_class, neutron_counts, anomaly
FROM jarvis_events ORDER BY ts DESC LIMIT 20;

-- 3. Events per classification in the last hour
SELECT spike_classification, COUNT(*), AVG(peak_psi), AVG(rpm)
FROM jarvis_events WHERE ts > NOW() - INTERVAL '1 hour'
GROUP BY spike_classification ORDER BY COUNT(*) DESC;

-- 4. Neutron coincidences in last hour
SELECT COUNT(*) AS coincident_events,
       SUM(neutron_counts) AS total_counts
FROM jarvis_events
WHERE ts > NOW() - INTERVAL '1 hour' AND neutron_coincidence = TRUE;

-- 5. Anomaly triage
SELECT ts, cycle_id, peak_psi, spike_classification, morphology_class, notes
FROM jarvis_events WHERE anomaly = TRUE ORDER BY ts DESC LIMIT 50;

-- 6. Duplicate cycle check (expect 0 rows)
SELECT cycle_id, COUNT(*) FROM jarvis_events
GROUP BY cycle_id HAVING COUNT(*) > 1;

-- 7. Ingest latency histogram
SELECT
    width_bucket(EXTRACT(EPOCH FROM (ingested_at - ts))*1000, 0, 500, 10) AS bucket,
    COUNT(*) AS n
FROM jarvis_events WHERE ts > NOW() - INTERVAL '1 hour'
GROUP BY bucket ORDER BY bucket;

-- 8. EXPLAIN ANALYZE — typical query
EXPLAIN ANALYZE
SELECT peak_psi, morphology_class, rise_time_us, neutron_counts
FROM jarvis_events
WHERE spike_classification = 'normal'
  AND ts BETWEEN NOW() - INTERVAL '1 hour' AND NOW()
ORDER BY ts DESC LIMIT 100;

-- 9. TimescaleDB chunk info
SELECT chunk_name, range_start, range_end, total_bytes
FROM timescaledb_information.chunks
WHERE hypertable_name = 'jarvis_events'
ORDER BY range_start DESC;

-- 10. Worker ingestion stats (last 5 min)
SELECT recorded_at, queue_depth, rows_inserted_total, lag_ms
FROM ingestion_stats
WHERE recorded_at > NOW() - INTERVAL '5 minutes'
ORDER BY recorded_at DESC;
"""


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(description="Jarvis ingestion pipeline validation")
    parser.add_argument("--duration", type=float, default=60.0,
                        help="Simulator duration in seconds (default 60)")
    parser.add_argument("--dsn", default="postgresql://jarvis:jarvis@localhost:5432/jarvis_db",
                        help="PostgreSQL DSN")
    parser.add_argument("--mode", choices=["direct", "http"], default="direct",
                        help="direct = worker; http = POST to api_server")
    parser.add_argument("--api-url", default="http://localhost:8080",
                        help="Base URL for HTTP mode")
    args = parser.parse_args()

    print(DIAGNOSTIC_SQL)

    async def _run():
        if args.mode == "direct":
            emitted, session_id = await _test_direct_worker(args.dsn, args.duration)
        else:
            emitted, session_id = await _test_http(args.api_url, args.duration)
        await _validate(args.dsn, emitted, session_id)

    asyncio.run(_run())


if __name__ == "__main__":
    main()
