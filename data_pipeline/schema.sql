-- TillYes Home Guardian — Phase 3 DuckDB Medallion Schema (Local-First)
-- Single local database file: database/home_guardian.duckdb (gitignored)
--
-- Layer responsibilities:
--   bronze : Immutable raw MQTT topics + JSON payloads + ingestion metadata
--   silver : Typed, deduplicated, timestamp-resolved, step-aware ultrasonic filtered,
--            and transparently quality-flagged sensor & LWT status records
--   gold   : Analytics-ready 1-minute windows, stitched occupancy sessions,
--            spatial zone transitions, false-alarm audit, and hourly device health

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS bronze.mqtt_raw (
    ingest_id        VARCHAR PRIMARY KEY,
    received_at      TIMESTAMPTZ NOT NULL,
    topic            VARCHAR NOT NULL,
    payload_json     VARCHAR NOT NULL,
    ingestion_source VARCHAR NOT NULL,
    ingested_at      TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Phase 6 Step 4 / Phase 7 Bridge: Local human-labeled walk-test intervals
-- Stored with session_id + link_topology for leak-free session/day evaluation splits.
CREATE TABLE IF NOT EXISTS bronze.ground_truth_labels (
    label_id           VARCHAR PRIMARY KEY,
    session_id         VARCHAR NOT NULL,
    scenario_code      VARCHAR NOT NULL,
    expected_room      VARCHAR NOT NULL,
    expected_occupied  BOOLEAN NOT NULL,
    expected_motion    BOOLEAN NOT NULL,
    lighting_condition VARCHAR NOT NULL,
    link_topology      VARCHAR NOT NULL,
    start_ts           TIMESTAMPTZ NOT NULL,
    end_ts             TIMESTAMPTZ NOT NULL,
    notes              VARCHAR,
    labeled_at         TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
