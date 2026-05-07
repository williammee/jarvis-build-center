/*
==========================================================================
Jarvis SQL Server — Schema Refinement
File: db_ingestion/schema_refinement_sqlserver.sql
Applies to: existing Jarvis database tables (jarvis_events, sessions, ingestion_stats)
Run once in SSMS connected to the Jarvis database.
==========================================================================
ASSUMPTIONS
  - Tables already exist (created by schema_sqlserver.sql).
  - id is already the PK on jarvis_events (IDENTITY bigint).
  - session_id is already the PK on sessions.
  - ingestion_stats has no PK (it's an append-only metrics table).
  All statements are idempotent (wrapped in IF NOT EXISTS checks).
==========================================================================
*/

USE [Jarvis];
GO

SET NOCOUNT ON;
GO

-- --------------------------------------------------------------------------
-- 1.  jarvis_events — unique dedup key
--     (cycle_id, ts) is the natural key used by the ingestion worker's
--     MERGE / INSERT-WHERE-NOT-EXISTS statements to prevent duplicates.
--     If your geometry guarantees (cycle_id, frame_index) is unique instead,
--     replace the constraint below accordingly.
-- --------------------------------------------------------------------------
IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE name = N'UQ_jarvis_events_cycle_ts'
      AND object_id = OBJECT_ID(N'dbo.jarvis_events')
)
BEGIN
    ALTER TABLE dbo.jarvis_events
        ADD CONSTRAINT UQ_jarvis_events_cycle_ts UNIQUE (cycle_id, ts);
    PRINT 'Created UQ_jarvis_events_cycle_ts';
END
GO

-- --------------------------------------------------------------------------
-- 2.  jarvis_events — CHECK constraints for data quality
-- --------------------------------------------------------------------------
IF NOT EXISTS (
    SELECT 1 FROM sys.check_constraints
    WHERE name = N'CK_jarvis_events_peak_psi'
      AND parent_object_id = OBJECT_ID(N'dbo.jarvis_events')
)
    ALTER TABLE dbo.jarvis_events
        ADD CONSTRAINT CK_jarvis_events_peak_psi CHECK (peak_psi IS NULL OR peak_psi >= 0);
GO

IF NOT EXISTS (
    SELECT 1 FROM sys.check_constraints
    WHERE name = N'CK_jarvis_events_rpm'
      AND parent_object_id = OBJECT_ID(N'dbo.jarvis_events')
)
    ALTER TABLE dbo.jarvis_events
        ADD CONSTRAINT CK_jarvis_events_rpm CHECK (rpm IS NULL OR rpm >= 0);
GO

IF NOT EXISTS (
    SELECT 1 FROM sys.check_constraints
    WHERE name = N'CK_jarvis_events_symmetry'
      AND parent_object_id = OBJECT_ID(N'dbo.jarvis_events')
)
    ALTER TABLE dbo.jarvis_events
        ADD CONSTRAINT CK_jarvis_events_symmetry
            CHECK (symmetry IS NULL OR (symmetry >= 0 AND symmetry <= 1));
GO

IF NOT EXISTS (
    SELECT 1 FROM sys.check_constraints
    WHERE name = N'CK_jarvis_events_neutron'
      AND parent_object_id = OBJECT_ID(N'dbo.jarvis_events')
)
    ALTER TABLE dbo.jarvis_events
        ADD CONSTRAINT CK_jarvis_events_neutron
            CHECK (neutron_counts IS NULL OR neutron_counts >= 0);
GO

IF NOT EXISTS (
    SELECT 1 FROM sys.check_constraints
    WHERE name = N'CK_jarvis_events_rise_time'
      AND parent_object_id = OBJECT_ID(N'dbo.jarvis_events')
)
    ALTER TABLE dbo.jarvis_events
        ADD CONSTRAINT CK_jarvis_events_rise_time
            CHECK (rise_time_us IS NULL OR rise_time_us >= 0);
GO

IF NOT EXISTS (
    SELECT 1 FROM sys.check_constraints
    WHERE name = N'CK_jarvis_events_fall_time'
      AND parent_object_id = OBJECT_ID(N'dbo.jarvis_events')
)
    ALTER TABLE dbo.jarvis_events
        ADD CONSTRAINT CK_jarvis_events_fall_time
            CHECK (fall_time_us IS NULL OR fall_time_us >= 0);
GO

-- --------------------------------------------------------------------------
-- 3.  jarvis_events — indexes for common query patterns
-- --------------------------------------------------------------------------

-- Time-range queries (most common access pattern)
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'idx_je_ts'
               AND object_id = OBJECT_ID(N'dbo.jarvis_events'))
    CREATE INDEX idx_je_ts ON dbo.jarvis_events (ts DESC)
        INCLUDE (cycle_id, peak_psi, anomaly);
GO

-- Session + time (dashboard per-run view)
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'idx_je_session_ts'
               AND object_id = OBJECT_ID(N'dbo.jarvis_events'))
    CREATE INDEX idx_je_session_ts
        ON dbo.jarvis_events (session_id, ts DESC)
        WHERE session_id IS NOT NULL;
GO

-- Anomaly filter + time (alert/monitoring queries)
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'idx_je_anomaly_ts'
               AND object_id = OBJECT_ID(N'dbo.jarvis_events'))
    CREATE INDEX idx_je_anomaly_ts
        ON dbo.jarvis_events (anomaly, ts DESC)
        WHERE anomaly = 1;
GO

-- Morphology class analytics
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'idx_je_morphology_ts'
               AND object_id = OBJECT_ID(N'dbo.jarvis_events'))
    CREATE INDEX idx_je_morphology_ts
        ON dbo.jarvis_events (morphology_class, ts DESC);
GO

-- Spike classification analytics
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'idx_je_spike_class_ts'
               AND object_id = OBJECT_ID(N'dbo.jarvis_events'))
    CREATE INDEX idx_je_spike_class_ts
        ON dbo.jarvis_events (spike_classification, ts DESC);
GO

-- Dedup key scan (used by MERGE during ingestion)
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'idx_je_cycle_ts'
               AND object_id = OBJECT_ID(N'dbo.jarvis_events'))
    CREATE INDEX idx_je_cycle_ts ON dbo.jarvis_events (cycle_id, ts);
GO

-- --------------------------------------------------------------------------
-- 4.  sessions — index on started_at for time-range session lookups
-- --------------------------------------------------------------------------
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'idx_sessions_started_at'
               AND object_id = OBJECT_ID(N'dbo.sessions'))
    CREATE INDEX idx_sessions_started_at ON dbo.sessions (started_at DESC);
GO

-- --------------------------------------------------------------------------
-- 5.  ingestion_stats — time-series monitoring indexes
-- --------------------------------------------------------------------------
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'idx_ingestion_stats_recorded_at'
               AND object_id = OBJECT_ID(N'dbo.ingestion_stats'))
    CREATE INDEX idx_ingestion_stats_recorded_at
        ON dbo.ingestion_stats (recorded_at DESC);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'idx_ingestion_stats_worker_recorded'
               AND object_id = OBJECT_ID(N'dbo.ingestion_stats'))
    CREATE INDEX idx_ingestion_stats_worker_recorded
        ON dbo.ingestion_stats (worker_id, recorded_at DESC);
GO

PRINT 'Schema refinement complete.';
GO
