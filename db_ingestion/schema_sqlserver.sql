/*
Jarvis SQL Server schema
Converted from PostgreSQL/TimescaleDB schema.sql for Microsoft SQL Server 2022+

Run this in SSMS after Jarvis database is created.
*/

USE [Jarvis];
GO

/* Optional grouping: sessions */
IF OBJECT_ID(N'dbo.sessions', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.sessions (
        session_id   UNIQUEIDENTIFIER NOT NULL CONSTRAINT PK_sessions PRIMARY KEY
            CONSTRAINT DF_sessions_session_id DEFAULT NEWID(),
        label        NVARCHAR(MAX) NULL,
        started_at   DATETIME2(7) NOT NULL CONSTRAINT DF_sessions_started_at DEFAULT SYSUTCDATETIME(),
        ended_at     DATETIME2(7) NULL,
        metadata     NVARCHAR(MAX) NULL,
        CONSTRAINT CK_sessions_metadata_json CHECK (metadata IS NULL OR ISJSON(metadata) = 1)
    );
END
GO

/* Main events table */
IF OBJECT_ID(N'dbo.jarvis_events', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.jarvis_events (
        id                    BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT PK_jarvis_events PRIMARY KEY,
        cycle_id              BIGINT NOT NULL,
        ts                    DATETIME2(7) NOT NULL,

        rpm                   FLOAT NULL,

        hall_offset_us        INT NULL,
        valve_close_us        INT NULL,

        peak_psi              FLOAT NULL,
        rise_time_us          INT NULL,
        fall_time_us          INT NULL,
        width_us              INT NULL,
        slope                 FLOAT NULL,
        symmetry              FLOAT NULL,
        energy_index          FLOAT NULL,
        spike_classification  NVARCHAR(100) NULL,

        collapse_intensity    FLOAT NULL,
        collapse_time_us      INT NULL,
        morphology_class      NVARCHAR(20) NULL,
        frame_index           BIGINT NULL,

        neutron_counts        SMALLINT NULL,
        neutron_coincidence   BIT NULL,

        anomaly               BIT NOT NULL CONSTRAINT DF_jarvis_events_anomaly DEFAULT 0,
        notes                 NVARCHAR(MAX) NULL,

        session_id            UNIQUEIDENTIFIER NULL,

        ingested_at           DATETIME2(7) NOT NULL CONSTRAINT DF_jarvis_events_ingested_at DEFAULT SYSUTCDATETIME(),

        CONSTRAINT FK_jarvis_events_sessions
            FOREIGN KEY (session_id) REFERENCES dbo.sessions(session_id),

        CONSTRAINT UQ_jarvis_events_cycle_ts UNIQUE (cycle_id, ts),

        CONSTRAINT CK_jarvis_events_peak_psi CHECK (peak_psi IS NULL OR peak_psi >= 0),
        CONSTRAINT CK_jarvis_events_rise_time CHECK (rise_time_us IS NULL OR rise_time_us >= 0),
        CONSTRAINT CK_jarvis_events_fall_time CHECK (fall_time_us IS NULL OR fall_time_us >= 0),
        CONSTRAINT CK_jarvis_events_symmetry CHECK (symmetry IS NULL OR (symmetry >= 0 AND symmetry <= 1)),
        CONSTRAINT CK_jarvis_events_neutron CHECK (neutron_counts IS NULL OR neutron_counts >= 0)
    );
END
GO

/* Indexes */
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'idx_je_ts' AND object_id = OBJECT_ID(N'dbo.jarvis_events'))
    CREATE INDEX idx_je_ts ON dbo.jarvis_events (ts DESC);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'idx_je_spike_class_ts' AND object_id = OBJECT_ID(N'dbo.jarvis_events'))
    CREATE INDEX idx_je_spike_class_ts ON dbo.jarvis_events (spike_classification, ts DESC);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'idx_je_morphology_ts' AND object_id = OBJECT_ID(N'dbo.jarvis_events'))
    CREATE INDEX idx_je_morphology_ts ON dbo.jarvis_events (morphology_class, ts DESC);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'idx_je_anomaly_ts' AND object_id = OBJECT_ID(N'dbo.jarvis_events'))
    CREATE INDEX idx_je_anomaly_ts ON dbo.jarvis_events (anomaly, ts DESC) WHERE anomaly = 1;
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'idx_je_session_ts' AND object_id = OBJECT_ID(N'dbo.jarvis_events'))
    CREATE INDEX idx_je_session_ts ON dbo.jarvis_events (session_id, ts DESC) WHERE session_id IS NOT NULL;
GO

/* Worker monitoring table */
IF OBJECT_ID(N'dbo.ingestion_stats', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.ingestion_stats (
        recorded_at           DATETIME2(7) NOT NULL CONSTRAINT DF_ingestion_stats_recorded_at DEFAULT SYSUTCDATETIME(),
        worker_id             NVARCHAR(255) NOT NULL,
        queue_depth           INT NOT NULL CONSTRAINT DF_ingestion_stats_queue_depth DEFAULT 0,
        rows_inserted_total   BIGINT NOT NULL CONSTRAINT DF_ingestion_stats_rows_inserted_total DEFAULT 0,
        rows_conflicted_total BIGINT NOT NULL CONSTRAINT DF_ingestion_stats_rows_conflicted_total DEFAULT 0,
        last_error            NVARCHAR(MAX) NULL,
        lag_ms                FLOAT NULL
    );
END
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'idx_ingestion_stats_recorded_at' AND object_id = OBJECT_ID(N'dbo.ingestion_stats'))
    CREATE INDEX idx_ingestion_stats_recorded_at ON dbo.ingestion_stats (recorded_at DESC);
GO
