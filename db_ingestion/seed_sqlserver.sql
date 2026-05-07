/*
Jarvis SQL Server seed data
Safe to run multiple times (idempotent inserts).
*/

USE [Jarvis];
GO

SET NOCOUNT ON;
GO

DECLARE @session_label_a NVARCHAR(100) = N'Demo Session A';
DECLARE @session_label_b NVARCHAR(100) = N'Demo Session B';

DECLARE @session_a UNIQUEIDENTIFIER;
DECLARE @session_b UNIQUEIDENTIFIER;

SELECT @session_a = session_id
FROM dbo.sessions
WHERE label = @session_label_a;

IF @session_a IS NULL
BEGIN
    INSERT INTO dbo.sessions (label, metadata)
    VALUES (@session_label_a, N'{"source":"seed","operator":"local-test"}');

    SELECT @session_a = session_id
    FROM dbo.sessions
    WHERE label = @session_label_a;
END

SELECT @session_b = session_id
FROM dbo.sessions
WHERE label = @session_label_b;

IF @session_b IS NULL
BEGIN
    INSERT INTO dbo.sessions (label, metadata)
    VALUES (@session_label_b, N'{"source":"seed","operator":"qa"}');

    SELECT @session_b = session_id
    FROM dbo.sessions
    WHERE label = @session_label_b;
END
GO

IF NOT EXISTS (
    SELECT 1
    FROM dbo.jarvis_events
    WHERE cycle_id = 1001 AND ts = '2026-05-07T16:00:00.0000000'
)
BEGIN
    INSERT INTO dbo.jarvis_events (
        cycle_id, ts, rpm,
        hall_offset_us, valve_close_us,
        peak_psi, rise_time_us, fall_time_us, width_us, slope, symmetry, energy_index, spike_classification,
        collapse_intensity, collapse_time_us, morphology_class, frame_index,
        neutron_counts, neutron_coincidence,
        anomaly, notes, session_id
    )
    SELECT
        1001, '2026-05-07T16:00:00.0000000', 1825.5,
        210, 740,
        125.4, 18, 24, 42, 3.10, 0.91, 12.3, N'normal',
        0.33, 9, N'A', 550001,
        2, 0,
        0, N'seed baseline event', s.session_id
    FROM dbo.sessions s
    WHERE s.label = N'Demo Session A';
END
GO

IF NOT EXISTS (
    SELECT 1
    FROM dbo.jarvis_events
    WHERE cycle_id = 1002 AND ts = '2026-05-07T16:00:01.0000000'
)
BEGIN
    INSERT INTO dbo.jarvis_events (
        cycle_id, ts, rpm,
        hall_offset_us, valve_close_us,
        peak_psi, rise_time_us, fall_time_us, width_us, slope, symmetry, energy_index, spike_classification,
        collapse_intensity, collapse_time_us, morphology_class, frame_index,
        neutron_counts, neutron_coincidence,
        anomaly, notes, session_id
    )
    SELECT
        1002, '2026-05-07T16:00:01.0000000', 1870.2,
        205, 735,
        146.8, 14, 27, 41, 3.68, 0.84, 13.1, N'early',
        0.58, 8, N'B', 550002,
        4, 1,
        1, N'seed anomaly event', s.session_id
    FROM dbo.sessions s
    WHERE s.label = N'Demo Session A';
END
GO

IF NOT EXISTS (
    SELECT 1
    FROM dbo.jarvis_events
    WHERE cycle_id = 1003 AND ts = '2026-05-07T16:00:02.0000000'
)
BEGIN
    INSERT INTO dbo.jarvis_events (
        cycle_id, ts, rpm,
        hall_offset_us, valve_close_us,
        peak_psi, rise_time_us, fall_time_us, width_us, slope, symmetry, energy_index, spike_classification,
        collapse_intensity, collapse_time_us, morphology_class, frame_index,
        neutron_counts, neutron_coincidence,
        anomaly, notes, session_id
    )
    SELECT
        1003, '2026-05-07T16:00:02.0000000', 1799.8,
        214, 746,
        121.7, 19, 22, 43, 2.95, 0.96, 11.8, N'normal',
        0.27, 10, N'A', 550003,
        1, 0,
        0, N'seed steady event', s.session_id
    FROM dbo.sessions s
    WHERE s.label = N'Demo Session B';
END
GO

IF NOT EXISTS (
    SELECT 1
    FROM dbo.ingestion_stats
    WHERE worker_id = N'worker-seed-1' AND recorded_at = '2026-05-07T16:00:05.0000000'
)
BEGIN
    INSERT INTO dbo.ingestion_stats (
        recorded_at,
        worker_id,
        queue_depth,
        rows_inserted_total,
        rows_conflicted_total,
        last_error,
        lag_ms
    )
    VALUES (
        '2026-05-07T16:00:05.0000000',
        N'worker-seed-1',
        0,
        3,
        0,
        NULL,
        12.7
    );
END
GO

/* Verification */
SELECT TOP (5) session_id, label, started_at
FROM dbo.sessions
ORDER BY started_at DESC;

SELECT TOP (10)
    cycle_id,
    ts,
    rpm,
    peak_psi,
    spike_classification,
    morphology_class,
    anomaly,
    session_id
FROM dbo.jarvis_events
ORDER BY ts DESC;

SELECT TOP (10)
    recorded_at,
    worker_id,
    queue_depth,
    rows_inserted_total,
    rows_conflicted_total,
    lag_ms
FROM dbo.ingestion_stats
ORDER BY recorded_at DESC;
GO
