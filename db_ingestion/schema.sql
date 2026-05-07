-- ============================================================
-- Jarvis → TimescaleDB Schema  (v2 — HTTP Event Ingestion)
-- PostgreSQL 14+  with  TimescaleDB 2.x
--
-- Maps exactly to the Jarvis POST /api/jarvis/ingestEvent payload:
--   cycle_id, timestamp, rpm, valve_timing, pressure_spike,
--   bubble_event, neutron, flags
-- ============================================================

CREATE EXTENSION IF NOT EXISTS timescaledb;
CREATE EXTENSION IF NOT EXISTS pgcrypto;   -- gen_random_uuid()

-- -------------------------------------------------------
-- Sessions  (optional grouping — attach via X-Session-Id header)
-- -------------------------------------------------------

CREATE TABLE IF NOT EXISTS sessions (
    session_id   UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    label        TEXT,
    started_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    ended_at     TIMESTAMPTZ,
    metadata     JSONB
);

-- -------------------------------------------------------
-- Main events hypertable
-- One row = one Jarvis cycle = one POST /api/jarvis/ingestEvent body
-- -------------------------------------------------------

CREATE TABLE IF NOT EXISTS jarvis_events (

    -- ── Internal identity ───────────────────────────────
    id                  BIGSERIAL,

    -- ── Jarvis-assigned keys ────────────────────────────
    cycle_id            BIGINT       NOT NULL,   -- Jarvis monotonic counter
    ts                  TIMESTAMPTZ  NOT NULL,   -- "timestamp" from payload

    -- ── Engine / mechanical ─────────────────────────────
    rpm                 DOUBLE PRECISION,

    -- ── Valve timing ────────────────────────────────────
    hall_offset_us      INTEGER,                 -- valve_timing.hall_offset
    valve_close_us      INTEGER,                 -- valve_timing.valve_close

    -- ── Pressure spike ──────────────────────────────────
    peak_psi            DOUBLE PRECISION
        CONSTRAINT chk_peak_psi    CHECK (peak_psi    >= 0),
    rise_time_us        INTEGER
        CONSTRAINT chk_rise_time   CHECK (rise_time_us >= 0),
    fall_time_us        INTEGER
        CONSTRAINT chk_fall_time   CHECK (fall_time_us >= 0),
    width_us            INTEGER,
    slope               DOUBLE PRECISION,
    symmetry            DOUBLE PRECISION
        CONSTRAINT chk_symmetry    CHECK (symmetry BETWEEN 0 AND 1),
    energy_index        DOUBLE PRECISION,
    spike_classification TEXT,                   -- "normal" | "early" | "late" …

    -- ── Bubble / cavitation event ───────────────────────
    collapse_intensity  DOUBLE PRECISION,
    collapse_time_us    INTEGER,
    morphology_class    TEXT,                    -- "A" | "B" | "C" | "D" …
    frame_index         BIGINT,

    -- ── Neutron ─────────────────────────────────────────
    neutron_counts      SMALLINT
        CONSTRAINT chk_neutron     CHECK (neutron_counts >= 0),
    neutron_coincidence BOOLEAN,

    -- ── Flags ───────────────────────────────────────────
    anomaly             BOOLEAN      NOT NULL DEFAULT FALSE,
    notes               TEXT,

    -- ── Session linkage (optional) ──────────────────────
    session_id          UUID         REFERENCES sessions(session_id),

    -- ── Ingestion audit ─────────────────────────────────
    ingested_at         TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- Dedup key: same cycle_id + same timestamp = same event.
-- ON CONFLICT (cycle_id, ts) DO NOTHING makes every POST idempotent.
ALTER TABLE jarvis_events
    ADD CONSTRAINT jarvis_events_cycle_ts_unique UNIQUE (cycle_id, ts);

-- -------------------------------------------------------
-- TimescaleDB hypertable (partition by event time, 1-day chunks)
-- -------------------------------------------------------

SELECT create_hypertable(
    'jarvis_events',
    'ts',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists       => TRUE
);

-- -------------------------------------------------------
-- Indexes
-- -------------------------------------------------------

CREATE INDEX IF NOT EXISTS idx_je_ts
    ON jarvis_events (ts DESC);

CREATE INDEX IF NOT EXISTS idx_je_spike_class_ts
    ON jarvis_events (spike_classification, ts DESC);

CREATE INDEX IF NOT EXISTS idx_je_morphology_ts
    ON jarvis_events (morphology_class, ts DESC);

CREATE INDEX IF NOT EXISTS idx_je_anomaly_ts
    ON jarvis_events (anomaly, ts DESC)
    WHERE anomaly = TRUE;

CREATE INDEX IF NOT EXISTS idx_je_session_ts
    ON jarvis_events (session_id, ts DESC)
    WHERE session_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_je_ts_brin
    ON jarvis_events USING BRIN (ts);

-- -------------------------------------------------------
-- Continuous aggregate: per-minute rollup  (uncomment after data flows)
-- -------------------------------------------------------
/*
CREATE MATERIALIZED VIEW jarvis_events_per_minute
WITH (timescaledb.continuous) AS
SELECT
    time_bucket('1 minute', ts)         AS bucket,
    spike_classification,
    morphology_class,
    COUNT(*)                            AS event_count,
    AVG(peak_psi)                       AS avg_peak_psi,
    MAX(peak_psi)                       AS max_peak_psi,
    AVG(rpm)                            AS avg_rpm,
    AVG(collapse_intensity)             AS avg_collapse_intensity,
    SUM(neutron_counts)                 AS total_neutron_counts,
    SUM(anomaly::int)                   AS anomaly_count
FROM jarvis_events
GROUP BY bucket, spike_classification, morphology_class
WITH NO DATA;

SELECT add_continuous_aggregate_policy(
    'jarvis_events_per_minute',
    start_offset      => INTERVAL '1 hour',
    end_offset        => INTERVAL '1 minute',
    schedule_interval => INTERVAL '1 minute'
);
*/

-- -------------------------------------------------------
-- Ingestion worker monitoring
-- -------------------------------------------------------

CREATE TABLE IF NOT EXISTS ingestion_stats (
    recorded_at             TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    worker_id               TEXT        NOT NULL,
    queue_depth             INTEGER     NOT NULL DEFAULT 0,
    rows_inserted_total     BIGINT      NOT NULL DEFAULT 0,
    rows_conflicted_total   BIGINT      NOT NULL DEFAULT 0,
    last_error              TEXT,
    lag_ms                  DOUBLE PRECISION
);

SELECT create_hypertable(
    'ingestion_stats',
    'recorded_at',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists       => TRUE
);
