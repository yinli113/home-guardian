-- TillYes Home Guardian — Phase 3 Reproducible Silver & Gold Medallion Build (DuckDB SQL)
--
-- Idempotent: safe to re-run after live MQTT ingestion or JSONL backfills.
-- Designed multi-node & multi-modal from day one (keyed on location, device_id, event_ts)
-- so Phase 4 (Freenove CAM YOLO) and Phase 5 (Multi-Link Wi-Fi CSI) plug in without schema rewrites.

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

-- ============================================================================
-- SILVER 0: Quarantine malformed / non-JSON Bronze rows (never silently drop)
-- ============================================================================
CREATE OR REPLACE TABLE silver.malformed_raw AS
SELECT
    ingest_id,
    received_at,
    topic,
    payload_json,
    ingestion_source,
    ingested_at,
    CASE
        WHEN payload_json IS NULL OR trim(payload_json) = '' THEN 'EMPTY_PAYLOAD'
        WHEN NOT json_valid(payload_json) THEN 'INVALID_JSON'
        ELSE 'UNKNOWN_CHANNEL'
    END AS reject_reason
FROM bronze.mqtt_raw
WHERE payload_json IS NULL
   OR trim(payload_json) = ''
   OR NOT json_valid(payload_json);

-- ============================================================================
-- SILVER 1: Device LWT & Online/Offline Lifecycle (%/status)
-- ============================================================================
CREATE OR REPLACE TABLE silver.device_status AS
WITH parsed AS (
    SELECT
        ingest_id,
        received_at,
        topic,
        ingestion_source,
        COALESCE(json_extract_string(payload_json, '$.location'), split_part(topic, '/', 2)) AS location,
        COALESCE(json_extract_string(payload_json, '$.device_id'), split_part(topic, '/', 3)) AS device_id,
        lower(COALESCE(json_extract_string(payload_json, '$.status'), 'unknown')) AS status,
        json_extract_string(payload_json, '$.fw_name') AS fw_name,
        json_extract_string(payload_json, '$.fw_version') AS fw_version,
        json_extract_string(payload_json, '$.ip') AS ip_address,
        TRY_CAST(json_extract_string(payload_json, '$.rssi_dbm') AS INTEGER) AS rssi_dbm,
        COALESCE(TRY_CAST(json_extract_string(payload_json, '$.ntp_synced') AS BOOLEAN), FALSE) AS ntp_synced,
        TRY_CAST(json_extract_string(payload_json, '$.utc_iso8601') AS TIMESTAMPTZ) AS device_utc_ts
    FROM bronze.mqtt_raw
    WHERE json_valid(payload_json)
      AND topic LIKE '%/status'
),
resolved AS (
    SELECT
        *,
        CASE
            WHEN ntp_synced AND device_utc_ts IS NOT NULL THEN device_utc_ts
            ELSE received_at
        END AS event_ts,
        CASE
            WHEN ntp_synced AND device_utc_ts IS NOT NULL THEN 'device_ntp'
            ELSE 'broker_received_at'
        END AS ts_source
    FROM parsed
),
dedup AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY location, device_id, status, date_trunc('second', event_ts), COALESCE(fw_version, '')
            ORDER BY received_at ASC, ingest_id ASC
        ) AS rn
    FROM resolved
)
SELECT
    ingest_id,
    location,
    device_id,
    event_ts,
    received_at,
    ts_source,
    status,
    (status = 'offline') AS is_lwt_offline,
    fw_name,
    fw_version,
    ip_address,
    rssi_dbm,
    ntp_synced,
    LAG(status) OVER (PARTITION BY location, device_id ORDER BY event_ts, received_at) AS prev_status,
    EXTRACT(EPOCH FROM (
        LEAD(event_ts) OVER (PARTITION BY location, device_id ORDER BY event_ts, received_at) - event_ts
    )) AS state_duration_s,
    ingestion_source
FROM dedup
WHERE rn = 1;

-- ============================================================================
-- SILVER 2: Typed, Deduplicated, Timestamp-Resolved, Step-Aware Filtered Sensor Stream
-- ============================================================================
CREATE OR REPLACE TABLE silver.sensor_readings AS
WITH parsed AS (
    SELECT
        ingest_id,
        received_at,
        topic,
        ingestion_source,
        COALESCE(json_extract_string(payload_json, '$.schema_version'), 'unknown') AS schema_version,
        COALESCE(json_extract_string(payload_json, '$.location'), split_part(topic, '/', 2)) AS location,
        COALESCE(json_extract_string(payload_json, '$.device_id'), split_part(topic, '/', 3)) AS device_id,
        COALESCE(json_extract_string(payload_json, '$.msg_type'), split_part(topic, '/', 4)) AS msg_type,
        json_extract_string(payload_json, '$.event') AS event_type,
        TRY_CAST(json_extract_string(payload_json, '$.uptime_ms') AS BIGINT) AS uptime_ms,
        TRY_CAST(json_extract_string(payload_json, '$.epoch_s') AS BIGINT) AS epoch_s,
        COALESCE(TRY_CAST(json_extract_string(payload_json, '$.ntp_synced') AS BOOLEAN), FALSE) AS ntp_synced,
        TRY_CAST(json_extract_string(payload_json, '$.sequence_id') AS BIGINT) AS sequence_id,
        COALESCE(json_extract_string(payload_json, '$.state'), 'UNKNOWN') AS device_state,
        TRY_CAST(json_extract_string(payload_json, '$.pir') AS BOOLEAN) AS pir,
        TRY_CAST(json_extract_string(payload_json, '$.distance_cm') AS DOUBLE) AS distance_cm_raw,
        TRY_CAST(json_extract_string(payload_json, '$.light_lux') AS DOUBLE) AS light_lux,
        TRY_CAST(json_extract_string(payload_json, '$.sound_level_raw') AS INTEGER) AS sound_level_raw,
        TRY_CAST(json_extract_string(payload_json, '$.sound_do') AS BOOLEAN) AS sound_do,
        TRY_CAST(json_extract_string(payload_json, '$.rssi_dbm') AS INTEGER) AS rssi_dbm,
        TRY_CAST(json_extract_string(payload_json, '$.mqtt_connected') AS BOOLEAN) AS mqtt_connected,
        TRY_CAST(json_extract_string(payload_json, '$.health.ultrasonic_ok') AS BOOLEAN) AS ultrasonic_ok,
        TRY_CAST(json_extract_string(payload_json, '$.health.bh1750_ok') AS BOOLEAN) AS bh1750_ok
    FROM bronze.mqtt_raw
    WHERE json_valid(payload_json)
      AND (topic LIKE '%/telemetry' OR topic LIKE '%/event')
),
-- Deduplicate exact MQTT retransmissions / overlapping JSONL backfills
dedup AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY
                location,
                device_id,
                msg_type,
                COALESCE(event_type, ''),
                COALESCE(sequence_id, -1),
                COALESCE(uptime_ms, -1),
                COALESCE(epoch_s, -1)
            ORDER BY received_at ASC, ingest_id ASC
        ) AS rn
    FROM parsed
),
ts_resolved AS (
    SELECT
        ingest_id,
        schema_version,
        location,
        device_id,
        msg_type,
        event_type,
        uptime_ms,
        epoch_s,
        ntp_synced,
        sequence_id,
        device_state,
        pir,
        distance_cm_raw,
        light_lux,
        sound_level_raw,
        sound_do,
        rssi_dbm,
        mqtt_connected,
        ultrasonic_ok,
        bh1750_ok,
        received_at,
        ingestion_source,
        -- Resolve event_ts cleanly: guard against pre-NTP epoch_s (< 1700000000)
        CASE
            WHEN ntp_synced AND epoch_s IS NOT NULL AND epoch_s >= 1700000000
                THEN to_timestamp(epoch_s)
            ELSE received_at
        END AS event_ts,
        CASE
            WHEN ntp_synced AND epoch_s IS NOT NULL AND epoch_s >= 1700000000
                THEN 'device_ntp'
            ELSE 'fallback_received_at'
        END AS ts_source,
        NOT (ntp_synced AND epoch_s IS NOT NULL AND epoch_s >= 1700000000) AS is_pre_ntp,
        -- Sub-second ordering key: preserves exact wall-clock order within integer NTP seconds
        CASE
            WHEN ntp_synced AND epoch_s IS NOT NULL AND epoch_s >= 1700000000
                 AND ABS(EXTRACT(EPOCH FROM (received_at - to_timestamp(epoch_s)))) <= 5.0
                THEN received_at
            WHEN ntp_synced AND epoch_s IS NOT NULL AND epoch_s >= 1700000000
                THEN to_timestamp(epoch_s)
            ELSE received_at
        END AS sort_ts,
        -- Raw lag between integer NTP second and Mac broker arrival (includes 0-999 ms quantization)
        CASE
            WHEN ntp_synced AND epoch_s IS NOT NULL AND epoch_s >= 1700000000
                THEN ROUND(EXTRACT(EPOCH FROM (received_at - to_timestamp(epoch_s))) * 1000.0, 1)
            ELSE NULL
        END AS ingest_lag_ms
    FROM dedup
    WHERE rn = 1
),
-- Adaptive room-wall distance baseline per node (85th percentile; adapts cleanly to any room)
node_baselines AS (
    SELECT
        location,
        device_id,
        QUANTILE_CONT(distance_cm_raw, 0.85) AS room_wall_baseline_cm
    FROM ts_resolved
    WHERE distance_cm_raw IS NOT NULL
    GROUP BY location, device_id
),
-- Cross-modal context & quality indicators evaluated over time windows
with_context AS (
    SELECT
        r.*,
        -- Was PIR active or did a PIR edge occur within +/- 2 seconds on the same node?
        COALESCE(
            BOOL_OR(
                COALESCE(r.pir, FALSE)
                OR r.event_type IN ('PIR_MOTION_START', 'PIR_MOTION_END')
            ) OVER (
                PARTITION BY r.location, r.device_id
                ORDER BY r.sort_ts
                RANGE BETWEEN INTERVAL '2 SECONDS' PRECEDING AND INTERVAL '2 SECONDS' FOLLOWING
            ),
            FALSE
        ) AS pir_nearby_2s,
        -- Centered 20 s window for sound_do stuck detector (catches stuck comparator from sample 1)
        AVG(CASE WHEN r.sound_do THEN 1.0 ELSE 0.0 END) OVER (
            PARTITION BY r.location, r.device_id
            ORDER BY r.sort_ts
            RANGE BETWEEN INTERVAL '10 SECONDS' PRECEDING AND INTERVAL '10 SECONDS' FOLLOWING
        ) AS sound_do_rate_20s,
        COUNT(r.sound_do) OVER (
            PARTITION BY r.location, r.device_id
            ORDER BY r.sort_ts
            RANGE BETWEEN INTERVAL '10 SECONDS' PRECEDING AND INTERVAL '10 SECONDS' FOLLOWING
        ) AS sound_do_samples_20s,
        nb.room_wall_baseline_cm
    FROM ts_resolved r
    LEFT JOIN node_baselines nb
      ON r.location = nb.location
     AND r.device_id = nb.device_id
),
-- Compute uniform 1 Hz telemetry neighbors so event bursts (2+ Hz) cannot fool jump persistence checks
tele_neighbors AS (
    SELECT
        ingest_id,
        location,
        device_id,
        sort_ts,
        distance_cm_raw,
        LAG(distance_cm_raw) OVER (
            PARTITION BY location, device_id ORDER BY sort_ts, sequence_id, ingest_id
        ) AS prev_tele_dist,
        LEAD(distance_cm_raw) OVER (
            PARTITION BY location, device_id ORDER BY sort_ts, sequence_id, ingest_id
        ) AS next_tele_dist,
        LAG(sort_ts) OVER (
            PARTITION BY location, device_id ORDER BY sort_ts, sequence_id, ingest_id
        ) AS prev_tele_ts,
        LEAD(sort_ts) OVER (
            PARTITION BY location, device_id ORDER BY sort_ts, sequence_id, ingest_id
        ) AS next_tele_ts
    FROM with_context
    WHERE msg_type = 'telemetry'
),
-- Attach surrounding 1 Hz telemetry anchors to every row (telemetry gets exact match; events get bracketing anchors)
with_anchors AS (
    SELECT
        w.*,
        CASE
            WHEN w.msg_type = 'telemetry' THEN t_exact.prev_tele_dist
            ELSE t_prev.distance_cm_raw
        END AS anchor_prev_dist,
        CASE
            WHEN w.msg_type = 'telemetry' THEN t_exact.next_tele_dist
            ELSE t_next.distance_cm_raw
        END AS anchor_next_dist,
        CASE
            WHEN w.msg_type = 'telemetry' THEN t_exact.prev_tele_ts
            ELSE t_prev.sort_ts
        END AS anchor_prev_ts,
        CASE
            WHEN w.msg_type = 'telemetry' THEN t_exact.next_tele_ts
            ELSE t_next.sort_ts
        END AS anchor_next_ts
    FROM with_context w
    LEFT JOIN tele_neighbors t_exact
      ON w.msg_type = 'telemetry'
     AND w.ingest_id = t_exact.ingest_id
    ASOF LEFT JOIN tele_neighbors t_prev
      ON w.location = t_prev.location
     AND w.device_id = t_prev.device_id
     AND w.sort_ts > t_prev.sort_ts
    ASOF LEFT JOIN tele_neighbors t_next
      ON w.location = t_next.location
     AND w.device_id = t_next.device_id
     AND w.sort_ts < t_next.sort_ts
),
-- Step-aware + cross-modal ultrasonic classification (zero slew-rate ratchet deadlock!)
dist_classified AS (
    SELECT
        *,
        CASE
            WHEN distance_cm_raw IS NULL THEN 'MISSING_NULL'
            -- Isolated 1-sample spike: jumps >= 40 cm from BOTH neighbors while neighbors agree (< 15 cm)
            WHEN anchor_prev_dist IS NOT NULL
             AND anchor_next_dist IS NOT NULL
             AND ABS(distance_cm_raw - anchor_prev_dist) >= 40.0
             AND ABS(anchor_next_dist - distance_cm_raw) >= 40.0
             AND ABS(anchor_next_dist - anchor_prev_dist) < 15.0
             AND pir_nearby_2s
             AND distance_cm_raw < anchor_prev_dist - 25.0
                THEN 'FAST_CROSSING'
            WHEN anchor_prev_dist IS NOT NULL
             AND anchor_next_dist IS NOT NULL
             AND ABS(distance_cm_raw - anchor_prev_dist) >= 40.0
             AND ABS(anchor_next_dist - distance_cm_raw) >= 40.0
             AND ABS(anchor_next_dist - anchor_prev_dist) < 15.0
                THEN 'SPIKE_FILTERED'
            -- Confirmed real step away from sensor (persists at new distance, no deadlock!)
            WHEN anchor_prev_dist IS NOT NULL
             AND (distance_cm_raw - anchor_prev_dist) >= 40.0
             AND (anchor_next_dist IS NULL OR ABS(anchor_next_dist - distance_cm_raw) < 25.0)
                THEN 'STEP_DEPART'
            -- Confirmed real step toward sensor (persists at new distance)
            WHEN anchor_prev_dist IS NOT NULL
             AND (anchor_prev_dist - distance_cm_raw) >= 40.0
             AND (anchor_next_dist IS NULL OR ABS(anchor_next_dist - distance_cm_raw) < 25.0)
                THEN 'STEP_ENTER'
            ELSE 'VALID'
        END AS distance_filter_tag
    FROM with_anchors
),
dist_cleaned AS (
    SELECT
        *,
        CASE
            WHEN distance_filter_tag = 'MISSING_NULL' THEN NULL
            WHEN distance_filter_tag = 'SPIKE_FILTERED'
                THEN ROUND((anchor_prev_dist + anchor_next_dist) / 2.0, 1)
            ELSE distance_cm_raw
        END AS distance_cm_clean
    FROM dist_classified
),
final_silver AS (
    SELECT
        ingest_id,
        schema_version,
        location,
        device_id,
        event_ts,
        sort_ts,
        received_at,
        ts_source,
        is_pre_ntp,
        ingest_lag_ms,
        msg_type,
        event_type,
        sequence_id,
        uptime_ms,
        device_state,
        pir,
        pir_nearby_2s,
        distance_cm_raw,
        distance_cm_clean,
        distance_filter_tag,
        ROUND(room_wall_baseline_cm, 1) AS room_wall_baseline_cm,
        -- Near-zone flag: object is at least 35 cm closer than the room's static wall baseline
        CASE
            WHEN distance_cm_clean IS NOT NULL AND room_wall_baseline_cm IS NOT NULL
                THEN (distance_cm_clean < room_wall_baseline_cm - 35.0)
            ELSE FALSE
        END AS is_near_zone,
        -- Signed ultrasonic velocity (cm/s) computed only across continuous (non-step) 1 Hz telemetry
        CASE
            WHEN msg_type = 'telemetry'
             AND distance_filter_tag NOT IN ('MISSING_NULL', 'STEP_DEPART', 'STEP_ENTER', 'FAST_CROSSING')
             AND anchor_prev_dist IS NOT NULL
             AND anchor_prev_ts IS NOT NULL
             AND EXTRACT(EPOCH FROM (sort_ts - anchor_prev_ts)) BETWEEN 0.5 AND 3.5
                THEN ROUND(
                    (distance_cm_clean - anchor_prev_dist)
                    / EXTRACT(EPOCH FROM (sort_ts - anchor_prev_ts)),
                    2
                )
            ELSE NULL
        END AS distance_velocity_cm_s,
        light_lux,
        sound_level_raw,
        sound_do,
        rssi_dbm,
        mqtt_connected,
        ultrasonic_ok,
        bh1750_ok,
        -- Transparent quality flags
        (device_state = 'WARMUP') AS is_warmup,
        (device_state = 'DEGRADED' OR NOT COALESCE(ultrasonic_ok, TRUE) OR NOT COALESCE(bh1750_ok, TRUE)) AS is_degraded,
        (COALESCE(sound_do, FALSE) AND COALESCE(sound_level_raw, 0) < 50
         AND sound_do_samples_20s >= 5 AND sound_do_rate_20s >= 0.95) AS sound_do_stuck_flag,
        -- Calibrated from real quiet-room capture (p50=5, p95=10, p99=34; real claps=621..4003)
        (COALESCE(sound_level_raw, 0) >= 80) AS is_acoustic_real,
        (event_type = 'SOUND_EVENT'
         AND COALESCE(sound_do, FALSE)
         AND COALESCE(sound_level_raw, 0) < 80
         AND sound_do_samples_20s >= 5
         AND sound_do_rate_20s >= 0.95) AS is_false_sound_event,
        ingestion_source
    FROM dist_cleaned
)
SELECT * FROM final_silver;

-- ============================================================================
-- SILVER 3: Event-Triggered Local YOLO Vision Detections (%/vision)
-- ============================================================================
CREATE OR REPLACE TABLE silver.vision_detections AS
WITH parsed AS (
    SELECT
        ingest_id,
        received_at,
        topic,
        ingestion_source,
        COALESCE(json_extract_string(payload_json, '$.schema_version'), 'unknown') AS schema_version,
        COALESCE(json_extract_string(payload_json, '$.location'), split_part(topic, '/', 2)) AS location,
        COALESCE(json_extract_string(payload_json, '$.device_id'), split_part(topic, '/', 3)) AS device_id,
        TRY_CAST(json_extract_string(payload_json, '$.sequence_id') AS BIGINT) AS sequence_id,
        TRY_CAST(json_extract_string(payload_json, '$.utc_iso8601') AS TIMESTAMPTZ) AS device_utc_ts,
        TRY_CAST(json_extract_string(payload_json, '$.epoch_s') AS BIGINT) AS epoch_s,
        COALESCE(json_extract_string(payload_json, '$.trigger_source_device'), 'unknown') AS trigger_source_device,
        COALESCE(json_extract_string(payload_json, '$.trigger_event'), 'UNKNOWN') AS trigger_event,
        TRY_CAST(json_extract_string(payload_json, '$.trigger_ts') AS TIMESTAMPTZ) AS trigger_ts,
        COALESCE(json_extract_string(payload_json, '$.camera_sensor'), 'UNKNOWN') AS camera_sensor,
        TRY_CAST(json_extract_string(payload_json, '$.image_width') AS INTEGER) AS image_width,
        TRY_CAST(json_extract_string(payload_json, '$.image_height') AS INTEGER) AS image_height,
        TRY_CAST(json_extract_string(payload_json, '$.jpeg_bytes') AS INTEGER) AS jpeg_bytes,
        TRY_CAST(json_extract_string(payload_json, '$.camera_capture_ms') AS DOUBLE) AS camera_capture_ms,
        TRY_CAST(json_extract_string(payload_json, '$.http_fetch_ms') AS DOUBLE) AS http_fetch_ms,
        TRY_CAST(json_extract_string(payload_json, '$.inference_ms') AS DOUBLE) AS inference_ms,
        TRY_CAST(json_extract_string(payload_json, '$.total_latency_ms') AS DOUBLE) AS total_latency_ms,
        COALESCE(json_extract_string(payload_json, '$.model'), 'unknown') AS model,
        COALESCE(json_extract_string(payload_json, '$.device_backend'), 'unknown') AS device_backend,
        TRY_CAST(json_extract_string(payload_json, '$.conf_threshold') AS DOUBLE) AS conf_threshold,
        COALESCE(TRY_CAST(json_extract_string(payload_json, '$.person_detected') AS BOOLEAN), FALSE) AS person_detected,
        COALESCE(TRY_CAST(json_extract_string(payload_json, '$.person_count') AS INTEGER), 0) AS person_count,
        COALESCE(TRY_CAST(json_extract_string(payload_json, '$.object_count') AS INTEGER), 0) AS object_count,
        TRY_CAST(json_extract_string(payload_json, '$.max_person_conf') AS DOUBLE) AS max_person_conf,
        COALESCE(TRY_CAST(json_extract_string(payload_json, '$.identity_enabled') AS BOOLEAN), FALSE) AS identity_enabled,
        COALESCE(TRY_CAST(json_extract_string(payload_json, '$.owner_detected') AS BOOLEAN), FALSE) AS owner_detected,
        TRY_CAST(json_extract_string(payload_json, '$.owner_max_similarity') AS DOUBLE) AS owner_max_similarity,
        COALESCE(TRY_CAST(json_extract_string(payload_json, '$.guest_count') AS INTEGER), 0) AS guest_count,
        COALESCE(
            TRY_CAST(json_extract_string(payload_json, '$.unverified_person_count') AS INTEGER),
            COALESCE(TRY_CAST(json_extract_string(payload_json, '$.person_count') AS INTEGER), 0)
        ) AS unverified_person_count,
        COALESCE(
            TRY_CAST(json_extract_string(payload_json, '$.min_guests_implied') AS INTEGER),
            GREATEST(0, COALESCE(TRY_CAST(json_extract_string(payload_json, '$.person_count') AS INTEGER), 0) - 1)
        ) AS min_guests_implied,
        COALESCE(
            CAST(json_extract(payload_json, '$.person_identities') AS VARCHAR[]),
            CAST([] AS VARCHAR[])
        ) AS person_identities,
        COALESCE(
            CAST(json_extract(payload_json, '$.detected_classes') AS VARCHAR[]),
            CAST([] AS VARCHAR[])
        ) AS detected_classes,
        list_filter(
            COALESCE(CAST(json_extract(payload_json, '$.detections') AS JSON[]), CAST([] AS JSON[])),
            lambda d: json_extract_string(d, '$.class') = 'person'
        ) AS person_detections_arr,
        json_extract_string(payload_json, '$.detections') AS detections_json
    FROM bronze.mqtt_raw
    WHERE json_valid(payload_json)
      AND topic LIKE '%/vision'
),
resolved AS (
    SELECT
        *,
        CASE
            WHEN device_utc_ts IS NOT NULL AND COALESCE(epoch_s, 0) >= 1700000000
                THEN device_utc_ts
            ELSE received_at
        END AS event_ts,
        CASE
            WHEN device_utc_ts IS NOT NULL AND COALESCE(epoch_s, 0) >= 1700000000
                THEN 'worker_utc'
            ELSE 'broker_received_at'
        END AS ts_source,
        CASE
            WHEN len(person_detections_arr) > 0
                THEN TRY_CAST(json_extract_string(person_detections_arr[1], '$.cx') AS DOUBLE)
            ELSE NULL
        END AS primary_person_cx,
        CASE
            WHEN len(person_detections_arr) > 0
                THEN TRY_CAST(json_extract_string(person_detections_arr[1], '$.cy') AS DOUBLE)
            ELSE NULL
        END AS primary_person_cy
    FROM parsed
),
dedup AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY location, device_id, date_trunc('second', event_ts), COALESCE(sequence_id, -1), trigger_event
            ORDER BY received_at ASC, ingest_id ASC
        ) AS rn
    FROM resolved
)
SELECT
    ingest_id,
    schema_version,
    location,
    device_id,
    event_ts,
    received_at,
    ts_source,
    sequence_id,
    trigger_source_device,
    trigger_event,
    trigger_ts,
    camera_sensor,
    image_width,
    image_height,
    jpeg_bytes,
    camera_capture_ms,
    http_fetch_ms,
    inference_ms,
    total_latency_ms,
    model,
    device_backend,
    conf_threshold,
    person_detected,
    person_count,
    object_count,
    max_person_conf,
    identity_enabled,
    owner_detected,
    owner_max_similarity,
    guest_count,
    unverified_person_count,
    min_guests_implied,
    person_identities,
    detected_classes,
    primary_person_cx,
    primary_person_cy,
    detections_json,
    ingestion_source
FROM dedup
WHERE rn = 1
ORDER BY location, device_id, event_ts;

-- ============================================================================
-- SILVER 4: Wireless Multi-Node Wi-Fi CSI Stream (%/csi)
-- Adaptive quiet baseline (instant_delta vs static_delta), rolling median,
-- unclipped MAD-based robust z-scores, hysteresis, and CSI x RSSI geometry tag.
-- ============================================================================
CREATE OR REPLACE TABLE silver.csi_readings AS
WITH parsed AS (
    SELECT
        ingest_id,
        received_at,
        topic,
        ingestion_source,
        COALESCE(json_extract_string(payload_json, '$.schema_version'), 'unknown') AS schema_version,
        COALESCE(json_extract_string(payload_json, '$.location'), split_part(topic, '/', 2)) AS location,
        COALESCE(json_extract_string(payload_json, '$.device_id'), split_part(topic, '/', 3)) AS device_id,
        COALESCE(lower(json_extract_string(payload_json, '$.link_topology')), 'router_anchored') AS link_topology,
        TRY_CAST(json_extract_string(payload_json, '$.sequence_id') AS BIGINT) AS sequence_id,
        TRY_CAST(json_extract_string(payload_json, '$.uptime_ms') AS BIGINT) AS uptime_ms,
        TRY_CAST(json_extract_string(payload_json, '$.utc_iso8601') AS TIMESTAMPTZ) AS device_utc_ts,
        TRY_CAST(json_extract_string(payload_json, '$.epoch_s') AS BIGINT) AS epoch_s,
        COALESCE(TRY_CAST(json_extract_string(payload_json, '$.ntp_synced') AS BOOLEAN), FALSE) AS ntp_synced,
        TRY_CAST(json_extract_string(payload_json, '$.ch') AS INTEGER) AS channel,
        COALESCE(TRY_CAST(json_extract_string(payload_json, '$.csi_frames') AS INTEGER), 0) AS csi_frames,
        COALESCE(TRY_CAST(json_extract_string(payload_json, '$.fwi_frames') AS INTEGER), 0) AS fwi_frames,
        COALESCE(TRY_CAST(json_extract_string(payload_json, '$.csi_dropped') AS INTEGER), 0) AS csi_dropped,
        COALESCE(TRY_CAST(json_extract_string(payload_json, '$.baseline_ready') AS BOOLEAN), FALSE) AS baseline_ready,
        TRY_CAST(json_extract_string(payload_json, '$.instant_delta') AS DOUBLE) AS instant_delta,
        TRY_CAST(json_extract_string(payload_json, '$.instant_peak') AS DOUBLE) AS instant_peak,
        TRY_CAST(json_extract_string(payload_json, '$.static_delta') AS DOUBLE) AS static_delta,
        TRY_CAST(json_extract_string(payload_json, '$.static_peak') AS DOUBLE) AS static_peak,
        TRY_CAST(json_extract_string(payload_json, '$.rssi_dbm') AS DOUBLE) AS rssi_dbm,
        TRY_CAST(json_extract_string(payload_json, '$.rssi_min') AS INTEGER) AS rssi_min,
        TRY_CAST(json_extract_string(payload_json, '$.rssi_max') AS INTEGER) AS rssi_max,
        TRY_CAST(json_extract_string(payload_json, '$.rssi_span') AS INTEGER) AS rssi_span,
        TRY_CAST(json_extract_string(payload_json, '$.noise_floor_dbm') AS DOUBLE) AS noise_floor_dbm,
        TRY_CAST(json_extract_string(payload_json, '$.mean_amp') AS DOUBLE) AS mean_amp,
        TRY_CAST(json_extract_string(payload_json, '$.band_low') AS DOUBLE) AS band_low,
        TRY_CAST(json_extract_string(payload_json, '$.band_mid') AS DOUBLE) AS band_mid,
        TRY_CAST(json_extract_string(payload_json, '$.band_high') AS DOUBLE) AS band_high,
        TRY_CAST(json_extract_string(payload_json, '$.subcarrier_std') AS DOUBLE) AS subcarrier_std
    FROM bronze.mqtt_raw
    WHERE json_valid(payload_json)
      AND topic LIKE '%/csi'
),
resolved AS (
    SELECT
        *,
        CASE
            WHEN ntp_synced AND device_utc_ts IS NOT NULL AND COALESCE(epoch_s, 0) >= 1700000000
                THEN device_utc_ts
            ELSE received_at
        END AS event_ts,
        CASE
            WHEN ntp_synced AND device_utc_ts IS NOT NULL AND COALESCE(epoch_s, 0) >= 1700000000
                THEN 'device_ntp'
            ELSE 'fallback_received_at'
        END AS ts_source
    FROM parsed
),
dedup AS (
    SELECT
        *,
        (ts_source = 'fallback_received_at') AS is_pre_ntp,
        CASE
            WHEN ts_source = 'device_ntp'
                THEN ROUND(EXTRACT(EPOCH FROM (received_at - event_ts)) * 1000.0, 1)
            ELSE NULL
        END AS ingest_lag_ms,
        ROW_NUMBER() OVER (
            PARTITION BY location, device_id, event_ts, COALESCE(sequence_id, -1)
            ORDER BY received_at ASC, ingest_id ASC
        ) AS rn
    FROM resolved
),
smoothed AS (
    SELECT
        *,
        MEDIAN(CASE WHEN csi_frames > 0 THEN instant_delta END) OVER (
            PARTITION BY location, device_id
            ORDER BY event_ts, sequence_id
            ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING
        ) AS instant_delta_med3,
        MEDIAN(CASE WHEN csi_frames > 0 THEN static_delta END) OVER (
            PARTITION BY location, device_id
            ORDER BY event_ts, sequence_id
            ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING
        ) AS static_delta_med3,
        MEDIAN(CASE WHEN csi_frames > 0 THEN rssi_dbm END) OVER (
            PARTITION BY location, device_id
            ORDER BY event_ts, sequence_id
            ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING
        ) AS rssi_med3
    FROM dedup
    WHERE rn = 1
),
with_baseline AS (
    SELECT
        *,
        -- 35th percentile across trailing ~2.5 min (600 x 250 ms) anchors on quiet air even during bursts
        QUANTILE_CONT(instant_delta_med3, 0.35) OVER (
            PARTITION BY location, device_id
            ORDER BY event_ts, sequence_id
            ROWS BETWEEN 600 PRECEDING AND CURRENT ROW
        ) AS instant_baseline,
        QUANTILE_CONT(static_delta_med3, 0.35) OVER (
            PARTITION BY location, device_id
            ORDER BY event_ts, sequence_id
            ROWS BETWEEN 600 PRECEDING AND CURRENT ROW
        ) AS static_baseline,
        MEDIAN(rssi_med3) OVER (
            PARTITION BY location, device_id
            ORDER BY event_ts, sequence_id
            ROWS BETWEEN 600 PRECEDING AND CURRENT ROW
        ) AS rssi_baseline
    FROM smoothed
),
with_mad AS (
    SELECT
        *,
        MEDIAN(ABS(instant_delta_med3 - instant_baseline)) OVER (
            PARTITION BY location, device_id
            ORDER BY event_ts, sequence_id
            ROWS BETWEEN 600 PRECEDING AND CURRENT ROW
        ) AS instant_mad,
        MEDIAN(ABS(static_delta_med3 - static_baseline)) OVER (
            PARTITION BY location, device_id
            ORDER BY event_ts, sequence_id
            ROWS BETWEEN 600 PRECEDING AND CURRENT ROW
        ) AS static_mad
    FROM with_baseline
),
with_zscore AS (
    SELECT
        *,
        -- Unclipped robust z-scores with safe physical noise floor
        CASE
            WHEN csi_frames > 0 AND instant_delta_med3 IS NOT NULL AND instant_baseline IS NOT NULL
                THEN ROUND(
                    (instant_delta_med3 - instant_baseline)
                    / GREATEST(COALESCE(1.4826 * instant_mad, 0.012), 0.012),
                    2
                )
            ELSE NULL
        END AS instant_z,
        CASE
            WHEN csi_frames > 0 AND static_delta_med3 IS NOT NULL AND static_baseline IS NOT NULL
                THEN ROUND(
                    (static_delta_med3 - static_baseline)
                    / GREATEST(COALESCE(1.4826 * static_mad, 0.015), 0.015),
                    2
                )
            ELSE NULL
        END AS static_z,
        CASE
            WHEN csi_frames > 0 AND rssi_med3 IS NOT NULL AND rssi_baseline IS NOT NULL
                THEN ROUND(rssi_med3 - rssi_baseline, 2)
            ELSE NULL
        END AS rssi_dev_db
    FROM with_mad
),
with_raw_flags AS (
    SELECT
        *,
        (csi_frames > 0 AND baseline_ready
         AND (COALESCE(instant_z, 0.0) >= 3.5 OR COALESCE(instant_delta_med3, 0.0) >= 0.14)) AS raw_motion_high,
        (csi_frames > 0 AND baseline_ready
         AND (COALESCE(instant_z, 0.0) >= 2.0 OR COALESCE(instant_delta_med3, 0.0) >= 0.09)) AS raw_motion_low,
        (csi_frames > 0 AND baseline_ready
         AND COALESCE(static_z, 0.0) >= 3.5
         AND COALESCE(static_delta_med3, 0.0) >= 0.14) AS raw_stationary
    FROM with_zscore
),
with_hysteresis AS (
    SELECT
        *,
        -- Hysteresis: enter on high threshold, sustain on lower threshold for up to 1.0 s (4 buckets)
        (
            raw_motion_high
            OR (
                raw_motion_low
                AND COALESCE(
                    BOOL_OR(raw_motion_high) OVER (
                        PARTITION BY location, device_id
                        ORDER BY event_ts, sequence_id
                        ROWS BETWEEN 4 PRECEDING AND 1 PRECEDING
                    ),
                    FALSE
                )
            )
        ) AS is_csi_motion,
        COALESCE(
            LAG(raw_stationary) OVER (
                PARTITION BY location, device_id
                ORDER BY event_ts, sequence_id
            ),
            FALSE
        ) AS prev_raw_stationary
    FROM with_raw_flags
),
classified AS (
    SELECT
        *,
        (NOT is_csi_motion AND raw_stationary AND prev_raw_stationary) AS is_csi_stationary
    FROM with_hysteresis
)
SELECT
    ingest_id,
    schema_version,
    location,
    device_id,
    event_ts,
    received_at,
    ts_source,
    is_pre_ntp,
    ingest_lag_ms,
    sequence_id,
    uptime_ms,
    channel,
    csi_frames,
    fwi_frames,
    csi_dropped,
    baseline_ready,
    ROUND(instant_delta, 4) AS instant_delta,
    ROUND(instant_peak, 4) AS instant_peak,
    ROUND(instant_delta_med3, 4) AS instant_delta_med3,
    ROUND(instant_baseline, 4) AS instant_baseline,
    instant_z,
    ROUND(static_delta, 4) AS static_delta,
    ROUND(static_peak, 4) AS static_peak,
    ROUND(static_delta_med3, 4) AS static_delta_med3,
    ROUND(static_baseline, 4) AS static_baseline,
    static_z,
    ROUND(rssi_dbm, 1) AS rssi_dbm,
    ROUND(rssi_med3, 1) AS rssi_med3,
    ROUND(rssi_baseline, 1) AS rssi_baseline,
    rssi_dev_db,
    rssi_min,
    rssi_max,
    rssi_span,
    ROUND(noise_floor_dbm, 1) AS noise_floor_dbm,
    ROUND(mean_amp, 1) AS mean_amp,
    ROUND(band_low, 3) AS band_low,
    ROUND(band_mid, 3) AS band_mid,
    ROUND(band_high, 3) AS band_high,
    ROUND(subcarrier_std, 3) AS subcarrier_std,
    is_csi_motion,
    is_csi_stationary,
    CASE
        WHEN COALESCE(csi_frames, 0) = 0 OR instant_delta IS NULL THEN 'NO_CSI_FRAMES'
        WHEN NOT baseline_ready THEN 'WARMUP'
        WHEN is_csi_motion AND (ABS(COALESCE(rssi_dev_db, 0.0)) >= 2.5 OR COALESCE(rssi_span, 0) >= 3)
            THEN 'DIRECT_LOS_CROSSING'
        WHEN is_csi_motion THEN 'OFF_AXIS_MULTIPATH'
        WHEN is_csi_stationary THEN 'STATIONARY_PRESENCE'
        ELSE 'QUIET'
    END AS csi_geometry_tag,
    link_topology,
    ingestion_source
FROM classified
ORDER BY location, device_id, event_ts, sequence_id;

-- ============================================================================
-- GOLD 1: 1-Minute Activity Windows (Multi-Node & Future-CSI Ready)
-- ============================================================================
CREATE OR REPLACE TABLE gold.activity_1m AS
WITH per_min AS (
    SELECT
        location,
        device_id,
        date_trunc('minute', event_ts) AS window_start,
        COUNT(*) AS total_packets,
        COUNT(*) FILTER (WHERE msg_type = 'telemetry') AS telemetry_count,
        COUNT(*) FILTER (WHERE msg_type = 'event') AS raw_event_count,
        COUNT(*) FILTER (WHERE is_warmup) AS warmup_packets,
        COUNT(*) FILTER (WHERE is_degraded) AS degraded_packets,

        -- PIR motion
        ROUND(
            100.0 * AVG(CASE WHEN pir THEN 1.0 ELSE 0.0 END) FILTER (WHERE msg_type = 'telemetry'),
            1
        ) AS pir_duty_pct,
        COUNT(*) FILTER (WHERE event_type = 'PIR_MOTION_START') AS pir_trigger_count,

        -- Ultrasonic (cleaned vs raw diagnostics)
        ROUND(MEDIAN(distance_cm_clean) FILTER (WHERE msg_type = 'telemetry'), 1) AS distance_median_cm,
        ROUND(MIN(distance_cm_clean) FILTER (WHERE msg_type = 'telemetry'), 1) AS distance_min_cm,
        ROUND(MAX(distance_cm_clean) FILTER (WHERE msg_type = 'telemetry'), 1) AS distance_max_cm,
        ROUND(
            100.0 * AVG(CASE WHEN is_near_zone THEN 1.0 ELSE 0.0 END) FILTER (WHERE msg_type = 'telemetry'),
            1
        ) AS near_zone_pct,
        COUNT(*) FILTER (WHERE distance_filter_tag = 'SPIKE_FILTERED') AS ultrasonic_spikes_filtered,
        COUNT(*) FILTER (WHERE distance_filter_tag IN ('STEP_ENTER', 'STEP_DEPART')) AS ultrasonic_step_changes,
        COUNT(*) FILTER (WHERE distance_filter_tag = 'FAST_CROSSING') AS ultrasonic_fast_crossings,

        -- Ambient Light
        ROUND(AVG(light_lux) FILTER (WHERE msg_type = 'telemetry'), 1) AS lux_mean,
        ROUND(
            MAX(light_lux) FILTER (WHERE msg_type = 'telemetry')
            - MIN(light_lux) FILTER (WHERE msg_type = 'telemetry'),
            1
        ) AS lux_swing,
        COUNT(*) FILTER (WHERE event_type = 'LIGHT_CHANGE') AS light_change_events,

        -- Acoustics (clean separation between real sounds and stuck-DO spam)
        MAX(sound_level_raw) AS sound_peak_max,
        ROUND(MEDIAN(sound_level_raw) FILTER (WHERE msg_type = 'telemetry'), 1) AS sound_median,
        COUNT(*) FILTER (WHERE is_acoustic_real) AS real_acoustic_packets,
        COUNT(*) FILTER (WHERE event_type = 'SOUND_EVENT' AND NOT is_false_sound_event) AS real_sound_events,
        COUNT(*) FILTER (WHERE is_false_sound_event) AS false_sound_do_events,

        -- RF Link (Phase 5 CSI columns will append cleanly beside RSSI)
        ROUND(AVG(rssi_dbm) FILTER (WHERE msg_type = 'telemetry'), 1) AS rssi_mean_dbm,
        ROUND(STDDEV_SAMP(rssi_dbm) FILTER (WHERE msg_type = 'telemetry'), 2) AS rssi_jitter_dbm
    FROM silver.sensor_readings
    GROUP BY location, device_id, date_trunc('minute', event_ts)
)
SELECT
    *,
    CASE
        WHEN telemetry_count > 0 AND degraded_packets >= total_packets THEN 'DEGRADED_ONLY'
        WHEN (COALESCE(pir_trigger_count, 0) > 0 OR COALESCE(pir_duty_pct, 0) > 0)
         AND (COALESCE(near_zone_pct, 0) >= 10 OR COALESCE(real_acoustic_packets, 0) > 0 OR COALESCE(light_change_events, 0) > 0)
            THEN 'ACTIVE_MULTIMODAL'
        WHEN COALESCE(pir_trigger_count, 0) > 0 OR COALESCE(pir_duty_pct, 0) > 0
            THEN 'ACTIVE_MOTION'
        WHEN COALESCE(near_zone_pct, 0) >= 20
            THEN 'STATIONARY_NEAR'
        WHEN COALESCE(real_acoustic_packets, 0) > 0
            THEN 'ACOUSTIC_ONLY'
        WHEN COALESCE(light_change_events, 0) > 0 OR COALESCE(false_sound_do_events, 0) > 0
            THEN 'AMBIENT_OR_FALSE_ALARM'
        ELSE 'QUIET'
    END AS minute_status
FROM per_min
ORDER BY location, device_id, window_start;

-- ============================================================================
-- GOLD 2: Stitched Occupancy Sessions (15 s Grace Window + Transparent Evidence)
-- ============================================================================
CREATE OR REPLACE TABLE gold.occupancy_sessions AS
WITH active_signals AS (
    SELECT
        location,
        device_id,
        sort_ts,
        event_ts,
        pir_nearby_2s,
        is_near_zone,
        distance_filter_tag,
        distance_cm_clean,
        is_acoustic_real,
        sound_level_raw,
        (event_type = 'LIGHT_CHANGE') AS is_light_event,
        light_lux,
        rssi_dbm
    FROM silver.sensor_readings
    WHERE NOT is_warmup
      AND (
          COALESCE(pir, FALSE)
          OR event_type = 'PIR_MOTION_START'
          OR is_near_zone
          OR distance_filter_tag IN ('STEP_ENTER', 'FAST_CROSSING')
          OR is_acoustic_real
          OR event_type = 'LIGHT_CHANGE'
      )
),
gaps AS (
    SELECT
        *,
        CASE
            WHEN LAG(sort_ts) OVER (PARTITION BY location, device_id ORDER BY sort_ts) IS NULL THEN 1
            WHEN EXTRACT(EPOCH FROM (
                sort_ts - LAG(sort_ts) OVER (PARTITION BY location, device_id ORDER BY sort_ts)
            )) > 15.0 THEN 1
            ELSE 0
        END AS is_new_session
    FROM active_signals
),
numbered AS (
    SELECT
        *,
        SUM(is_new_session) OVER (
            PARTITION BY location, device_id ORDER BY sort_ts
        ) AS session_id
    FROM gaps
),
agg AS (
    SELECT
        location,
        device_id,
        session_id,
        MIN(event_ts) AS session_start,
        MAX(event_ts) AS session_end,
        ROUND(GREATEST(1.0, EXTRACT(EPOCH FROM (MAX(sort_ts) - MIN(sort_ts)))), 1) AS duration_s,
        COUNT(*) AS active_packet_count,
        BOOL_OR(pir_nearby_2s) AS has_pir,
        BOOL_OR(is_near_zone OR distance_filter_tag IN ('STEP_ENTER', 'FAST_CROSSING')) AS has_ultrasonic,
        BOOL_OR(is_acoustic_real) AS has_acoustic,
        BOOL_OR(is_light_event) AS has_lux,
        ROUND(MIN(distance_cm_clean), 1) AS min_distance_cm,
        MAX(sound_level_raw) AS peak_sound_raw,
        ROUND(MAX(light_lux) - MIN(light_lux), 1) AS lux_range
    FROM numbered
    GROUP BY location, device_id, session_id
),
with_vision AS (
    SELECT
        a.*,
        COUNT(v.ingest_id) AS vision_checks,
        COALESCE(BOOL_OR(v.person_detected), FALSE) AS vision_person_confirmed,
        COALESCE(MAX(v.person_count), 0) AS vision_max_person_count,
        ROUND(MAX(v.max_person_conf), 3) AS vision_max_person_conf
    FROM agg a
    LEFT JOIN silver.vision_detections v
      ON v.location = a.location
     AND v.event_ts BETWEEN a.session_start - INTERVAL '2 SECONDS'
                        AND a.session_end + INTERVAL '10 SECONDS'
    GROUP BY
        a.location, a.device_id, a.session_id, a.session_start, a.session_end,
        a.duration_s, a.active_packet_count, a.has_pir, a.has_ultrasonic,
        a.has_acoustic, a.has_lux, a.min_distance_cm, a.peak_sound_raw, a.lux_range
),
with_csi AS (
    SELECT
        w.*,
        COUNT(c.ingest_id) AS csi_active_packets,
        (COUNT(c.ingest_id) > 0) AS csi_corroborated,
        ROUND(MAX(c.instant_z), 2) AS csi_max_instant_z,
        COUNT(*) FILTER (WHERE c.csi_geometry_tag = 'DIRECT_LOS_CROSSING') AS csi_direct_los_packets
    FROM with_vision w
    LEFT JOIN silver.csi_readings c
      ON c.location = w.location
     AND (c.is_csi_motion OR c.is_csi_stationary)
     AND c.event_ts BETWEEN w.session_start - INTERVAL '2 SECONDS'
                        AND w.session_end + INTERVAL '5 SECONDS'
    GROUP BY
        w.location, w.device_id, w.session_id, w.session_start, w.session_end,
        w.duration_s, w.active_packet_count, w.has_pir, w.has_ultrasonic,
        w.has_acoustic, w.has_lux, w.min_distance_cm, w.peak_sound_raw, w.lux_range,
        w.vision_checks, w.vision_person_confirmed, w.vision_max_person_count, w.vision_max_person_conf
)
SELECT
    location,
    device_id,
    session_id,
    session_start,
    session_end,
    duration_s,
    active_packet_count,
    (CAST(has_pir AS INTEGER) + CAST(has_ultrasonic AS INTEGER) + CAST(has_acoustic AS INTEGER)
     + CAST(has_lux AS INTEGER) + CAST(vision_person_confirmed AS INTEGER)
     + CAST(csi_corroborated AS INTEGER)) AS modality_count,
    list_filter(
        [
            CASE WHEN has_pir THEN 'pir' END,
            CASE WHEN has_ultrasonic THEN 'ultrasonic' END,
            CASE WHEN has_acoustic THEN 'acoustic' END,
            CASE WHEN has_lux THEN 'lux' END,
            CASE WHEN vision_person_confirmed THEN 'cam_yolo' END,
            CASE WHEN csi_corroborated THEN 'wifi_csi' END
        ],
        lambda x: x IS NOT NULL
    ) AS evidence_sources,
    CASE
        WHEN (CAST(has_pir AS INTEGER) + CAST(has_ultrasonic AS INTEGER) + CAST(has_acoustic AS INTEGER)
              + CAST(has_lux AS INTEGER) + CAST(vision_person_confirmed AS INTEGER)
              + CAST(csi_corroborated AS INTEGER)) >= 2
            THEN 'CONFIRMED_MULTIMODAL'
        WHEN has_pir THEN 'ACTIVE_MOTION'
        WHEN has_ultrasonic THEN 'STATIONARY_NEAR'
        WHEN has_acoustic THEN 'ACOUSTIC_EVENT_ONLY'
        ELSE 'AMBIENT_ONLY_CANDIDATE'
    END AS session_class,
    min_distance_cm,
    peak_sound_raw,
    lux_range,
    vision_checks,
    vision_person_confirmed,
    vision_max_person_count,
    vision_max_person_conf,
    csi_active_packets,
    csi_corroborated,
    csi_max_instant_z,
    csi_direct_los_packets
FROM with_csi
ORDER BY location, device_id, session_start;

-- ============================================================================
-- GOLD 3: Spatial Zone Transitions ("Where Did the Person Move / Go?")
-- Single-node coarse trajectories today; upgrades directly to multi-node room funnels
-- ============================================================================
CREATE OR REPLACE TABLE gold.zone_transitions AS
WITH tele_1hz AS (
    SELECT
        location,
        device_id,
        event_ts,
        sort_ts,
        distance_cm_clean,
        distance_filter_tag,
        distance_velocity_cm_s,
        room_wall_baseline_cm,
        is_near_zone,
        pir_nearby_2s,
        is_acoustic_real,
        is_degraded,
        light_lux,
        LAG(is_near_zone) OVER (
            PARTITION BY location, device_id ORDER BY sort_ts, sequence_id
        ) AS prev_is_near_zone,
        light_lux - LAG(light_lux, 5) OVER (
            PARTITION BY location, device_id ORDER BY sort_ts, sequence_id
        ) AS lux_delta_5s
    FROM silver.sensor_readings
    WHERE msg_type = 'telemetry'
      AND NOT is_warmup
),
zoned AS (
    SELECT
        *,
        CASE
            WHEN is_degraded AND distance_cm_clean IS NULL AND NOT pir_nearby_2s
                THEN 'DEGRADED_BLIND'
            WHEN distance_filter_tag = 'FAST_CROSSING'
                THEN 'FAST_CROSSING'
            WHEN COALESCE(lux_delta_5s, 0) <= -40.0 AND COALESCE(light_lux, 999) < 40.0 AND NOT is_near_zone
                THEN 'LIGHTS_OFF_EXIT'
            WHEN (distance_filter_tag = 'STEP_DEPART' AND NOT is_near_zone)
              OR (COALESCE(prev_is_near_zone, FALSE) AND NOT is_near_zone AND COALESCE(distance_velocity_cm_s, 0) >= 15.0)
                THEN 'DEPARTING'
            WHEN (distance_filter_tag = 'STEP_ENTER' AND NOT COALESCE(prev_is_near_zone, FALSE))
              OR (NOT COALESCE(prev_is_near_zone, FALSE) AND COALESCE(distance_velocity_cm_s, 0) <= -15.0
                  AND distance_cm_clean < COALESCE(room_wall_baseline_cm, 250.0) - 20.0)
                THEN 'APPROACHING'
            WHEN is_near_zone AND (pir_nearby_2s OR is_acoustic_real)
                THEN 'NEAR_ZONE_ACTIVE'
            WHEN is_near_zone
                THEN 'NEAR_ZONE_STATIONARY'
            WHEN pir_nearby_2s OR is_acoustic_real
                THEN 'ROOM_MOTION_OFF_AXIS'
            ELSE 'EMPTY_WALL'
        END AS zone_state
    FROM tele_1hz
),
runs AS (
    SELECT
        *,
        LAG(zone_state) OVER (PARTITION BY location, device_id ORDER BY sort_ts) AS prev_zone,
        LAG(distance_cm_clean) OVER (PARTITION BY location, device_id ORDER BY sort_ts) AS distance_before_cm,
        CASE
            WHEN zone_state IS DISTINCT FROM LAG(zone_state) OVER (PARTITION BY location, device_id ORDER BY sort_ts)
                THEN 1
            ELSE 0
        END AS is_transition
    FROM zoned
),
run_groups AS (
    SELECT
        *,
        SUM(is_transition) OVER (PARTITION BY location, device_id ORDER BY sort_ts) AS run_id
    FROM runs
),
run_summary AS (
    SELECT
        location,
        device_id,
        run_id,
        ANY_VALUE(zone_state) AS to_zone,
        MIN(event_ts) AS transition_ts,
        MIN(sort_ts) AS run_start_ts,
        MAX(sort_ts) AS run_end_ts,
        ROUND(GREATEST(1.0, EXTRACT(EPOCH FROM (MAX(sort_ts) - MIN(sort_ts))) + 1.0), 1) AS dwell_s,
        FIRST(prev_zone ORDER BY sort_ts) AS from_zone,
        ROUND(FIRST(distance_before_cm ORDER BY sort_ts), 1) AS distance_before_cm,
        ROUND(FIRST(distance_cm_clean ORDER BY sort_ts), 1) AS distance_after_cm,
        ROUND(FIRST(light_lux ORDER BY sort_ts), 1) AS light_lux,
        ROUND(FIRST(lux_delta_5s ORDER BY sort_ts), 1) AS lux_delta_5s,
        BOOL_OR(pir_nearby_2s) AS pir_involved,
        BOOL_OR(is_acoustic_real) AS acoustic_involved,
        FIRST(distance_filter_tag ORDER BY sort_ts) AS trigger_distance_tag
    FROM run_groups
    GROUP BY location, device_id, run_id
),
run_with_vision AS (
    SELECT
        r.*,
        COUNT(v.ingest_id) AS vision_checks,
        COALESCE(BOOL_OR(v.person_detected), FALSE) AS vision_person_confirmed,
        COALESCE(MAX(v.person_count), 0) AS vision_person_count,
        ROUND(MAX(v.max_person_conf), 3) AS vision_max_person_conf
    FROM run_summary r
    LEFT JOIN silver.vision_detections v
      ON v.location = r.location
     AND v.event_ts BETWEEN r.transition_ts - INTERVAL '2 SECONDS'
                        AND r.transition_ts + INTERVAL '10 SECONDS'
    GROUP BY
        r.location, r.device_id, r.run_id, r.to_zone, r.transition_ts,
        r.run_start_ts, r.run_end_ts, r.dwell_s, r.from_zone,
        r.distance_before_cm, r.distance_after_cm, r.light_lux, r.lux_delta_5s,
        r.pir_involved, r.acoustic_involved, r.trigger_distance_tag
),
run_with_csi AS (
    SELECT
        rv.*,
        (COUNT(c.ingest_id) > 0) AS csi_corroborated,
        ROUND(MAX(c.instant_z), 2) AS csi_max_instant_z,
        COALESCE(BOOL_OR(c.csi_geometry_tag = 'DIRECT_LOS_CROSSING'), FALSE) AS csi_direct_los
    FROM run_with_vision rv
    LEFT JOIN silver.csi_readings c
      ON c.location = rv.location
     AND (c.is_csi_motion OR c.is_csi_stationary)
     AND c.event_ts BETWEEN rv.transition_ts - INTERVAL '2 SECONDS'
                        AND rv.transition_ts + INTERVAL '5 SECONDS'
    GROUP BY
        rv.location, rv.device_id, rv.run_id, rv.to_zone, rv.transition_ts,
        rv.run_start_ts, rv.run_end_ts, rv.dwell_s, rv.from_zone,
        rv.distance_before_cm, rv.distance_after_cm, rv.light_lux, rv.lux_delta_5s,
        rv.pir_involved, rv.acoustic_involved, rv.trigger_distance_tag,
        rv.vision_checks, rv.vision_person_confirmed, rv.vision_person_count, rv.vision_max_person_conf
)
SELECT
    location,
    device_id,
    run_id AS transition_seq,
    transition_ts,
    COALESCE(from_zone, 'SESSION_START') AS from_zone,
    to_zone,
    dwell_s,
    distance_before_cm,
    distance_after_cm,
    light_lux,
    lux_delta_5s,
    list_filter(
        [
            CASE WHEN pir_involved THEN 'pir' END,
            CASE WHEN trigger_distance_tag IN ('STEP_ENTER', 'STEP_DEPART', 'FAST_CROSSING')
                   OR to_zone IN ('NEAR_ZONE_ACTIVE', 'NEAR_ZONE_STATIONARY', 'APPROACHING', 'DEPARTING')
                 THEN 'ultrasonic' END,
            CASE WHEN acoustic_involved THEN 'acoustic' END,
            CASE WHEN to_zone = 'LIGHTS_OFF_EXIT' THEN 'lux' END,
            CASE WHEN vision_person_confirmed THEN 'cam_yolo' END,
            CASE WHEN csi_corroborated THEN 'wifi_csi' END
        ],
        lambda x: x IS NOT NULL
    ) AS evidence_sources,
    vision_checks,
    vision_person_confirmed,
    vision_person_count,
    vision_max_person_conf,
    csi_corroborated,
    csi_max_instant_z,
    csi_direct_los
FROM run_with_csi
WHERE from_zone IS NOT NULL
ORDER BY location, device_id, transition_ts;

-- ============================================================================
-- GOLD 4: False-Alarm & Signal Quality Breakdown (Raw vs. Silver-Verified)
-- ============================================================================
CREATE OR REPLACE TABLE gold.false_alarm_breakdown AS
SELECT
    location,
    device_id,
    date_trunc('hour', event_ts) AS hour_start,
    COUNT(*) FILTER (WHERE msg_type = 'event') AS total_raw_events,
    COUNT(*) FILTER (WHERE event_type = 'SOUND_EVENT') AS raw_sound_events,
    COUNT(*) FILTER (WHERE is_false_sound_event) AS false_sound_do_stuck_events,
    COUNT(*) FILTER (WHERE event_type = 'SOUND_EVENT' AND NOT is_false_sound_event) AS verified_real_sound_events,
    COUNT(*) FILTER (WHERE event_type = 'PIR_MOTION_START') AS pir_start_events,
    COUNT(*) FILTER (WHERE event_type = 'LIGHT_CHANGE') AS light_change_events,
    COUNT(*) FILTER (WHERE distance_filter_tag = 'SPIKE_FILTERED') AS ultrasonic_spikes_removed,
    COUNT(*) FILTER (WHERE distance_filter_tag = 'FAST_CROSSING') AS ultrasonic_fast_crossings_preserved,
    COUNT(*) FILTER (WHERE distance_filter_tag IN ('STEP_ENTER', 'STEP_DEPART')) AS ultrasonic_real_steps_preserved,
    COUNT(*) FILTER (WHERE is_warmup) AS warmup_rows_flagged,
    ROUND(
        100.0 * COUNT(*) FILTER (WHERE is_false_sound_event)
        / NULLIF(COUNT(*) FILTER (WHERE msg_type = 'event'), 0),
        1
    ) AS false_sound_share_of_events_pct
FROM silver.sensor_readings
GROUP BY location, device_id, date_trunc('hour', event_ts)
ORDER BY location, device_id, hour_start;

-- ============================================================================
-- GOLD 5: Hourly Device & LWT Health Rollups (Multisensor + Vision + CSI Nodes)
-- ============================================================================
CREATE OR REPLACE TABLE gold.device_health_hourly AS
WITH tele_hourly AS (
    SELECT
        location,
        device_id,
        date_trunc('hour', event_ts) AS hour_start,
        MIN(event_ts) AS first_seen_ts,
        MAX(event_ts) AS last_seen_ts,
        COUNT(*) FILTER (WHERE msg_type = 'telemetry') AS telemetry_ticks,
        -- Expected 1 Hz ticks across active span in this hour
        GREATEST(
            1,
            CAST(EXTRACT(EPOCH FROM (MAX(event_ts) - MIN(event_ts))) AS BIGINT) + 1
        ) AS observed_span_s,
        ROUND(100.0 * AVG(CASE WHEN NOT is_pre_ntp THEN 1.0 ELSE 0.0 END), 1) AS ntp_synced_pct,
        ROUND(MEDIAN(ingest_lag_ms), 1) AS ingest_lag_p50_ms,
        ROUND(QUANTILE_CONT(ingest_lag_ms, 0.95), 1) AS ingest_lag_p95_ms,
        ROUND(AVG(rssi_dbm) FILTER (WHERE msg_type = 'telemetry'), 1) AS rssi_mean_dbm,
        MIN(rssi_dbm) FILTER (WHERE msg_type = 'telemetry') AS rssi_min_dbm,
        ROUND(100.0 * AVG(CASE WHEN ultrasonic_ok THEN 1.0 ELSE 0.0 END) FILTER (WHERE msg_type = 'telemetry'), 1) AS ultrasonic_ok_pct,
        ROUND(100.0 * AVG(CASE WHEN bh1750_ok THEN 1.0 ELSE 0.0 END) FILTER (WHERE msg_type = 'telemetry'), 1) AS bh1750_ok_pct,
        ROUND(100.0 * AVG(CASE WHEN is_degraded THEN 1.0 ELSE 0.0 END) FILTER (WHERE msg_type = 'telemetry'), 1) AS degraded_pct,
        ROUND(100.0 * AVG(CASE WHEN sound_do_stuck_flag THEN 1.0 ELSE 0.0 END) FILTER (WHERE msg_type = 'telemetry'), 1) AS sound_do_stuck_pct
    FROM silver.sensor_readings
    GROUP BY location, device_id, date_trunc('hour', event_ts)
),
csi_hourly AS (
    SELECT
        location,
        device_id,
        date_trunc('hour', event_ts) AS hour_start,
        MIN(event_ts) AS first_seen_ts,
        MAX(event_ts) AS last_seen_ts,
        COUNT(*) AS csi_packets,
        GREATEST(
            1,
            CAST(EXTRACT(EPOCH FROM (MAX(event_ts) - MIN(event_ts))) AS BIGINT) + 1
        ) AS observed_span_s,
        ROUND(100.0 * AVG(CASE WHEN NOT is_pre_ntp THEN 1.0 ELSE 0.0 END), 1) AS ntp_synced_pct,
        ROUND(MEDIAN(ingest_lag_ms), 1) AS ingest_lag_p50_ms,
        ROUND(QUANTILE_CONT(ingest_lag_ms, 0.95), 1) AS ingest_lag_p95_ms,
        ROUND(AVG(rssi_dbm) FILTER (WHERE csi_frames > 0), 1) AS rssi_mean_dbm,
        CAST(MIN(rssi_min) FILTER (WHERE csi_frames > 0) AS INTEGER) AS rssi_min_dbm,
        COALESCE(SUM(csi_frames), 0) AS csi_frames_total,
        COALESCE(SUM(csi_dropped), 0) AS csi_dropped_total
    FROM silver.csi_readings
    GROUP BY location, device_id, date_trunc('hour', event_ts)
),
lwt_hourly AS (
    SELECT
        location,
        device_id,
        date_trunc('hour', event_ts) AS hour_start,
        COUNT(*) FILTER (WHERE status = 'online') AS online_events,
        COUNT(*) FILTER (WHERE is_lwt_offline) AS lwt_offline_drops,
        MAX(fw_version) AS latest_fw_version
    FROM silver.device_status
    GROUP BY location, device_id, date_trunc('hour', event_ts)
),
all_keys AS (
    SELECT location, device_id, hour_start FROM tele_hourly
    UNION
    SELECT location, device_id, hour_start FROM csi_hourly
    UNION
    SELECT location, device_id, hour_start FROM lwt_hourly
)
SELECT
    k.location,
    k.device_id,
    k.hour_start,
    l.latest_fw_version,
    COALESCE(t.first_seen_ts, c.first_seen_ts) AS first_seen_ts,
    COALESCE(t.last_seen_ts, c.last_seen_ts) AS last_seen_ts,
    COALESCE(t.telemetry_ticks, c.csi_packets, 0) AS telemetry_ticks,
    COALESCE(t.observed_span_s, c.observed_span_s, 0) AS observed_span_s,
    CASE
        WHEN t.observed_span_s IS NOT NULL
            THEN ROUND(LEAST(100.0, 100.0 * t.telemetry_ticks / NULLIF(t.observed_span_s, 0)), 1)
        WHEN c.observed_span_s IS NOT NULL
            -- CSI publishes at 4 Hz (expected 4 buckets/s)
            THEN ROUND(LEAST(100.0, 100.0 * c.csi_packets / NULLIF(c.observed_span_s * 4.0, 0)), 1)
        ELSE NULL
    END AS telemetry_delivery_pct,
    COALESCE(l.online_events, 0) AS online_events,
    COALESCE(l.lwt_offline_drops, 0) AS lwt_offline_drops,
    COALESCE(t.ntp_synced_pct, c.ntp_synced_pct) AS ntp_synced_pct,
    COALESCE(t.ingest_lag_p50_ms, c.ingest_lag_p50_ms) AS ingest_lag_p50_ms,
    COALESCE(t.ingest_lag_p95_ms, c.ingest_lag_p95_ms) AS ingest_lag_p95_ms,
    COALESCE(t.rssi_mean_dbm, c.rssi_mean_dbm) AS rssi_mean_dbm,
    COALESCE(t.rssi_min_dbm, c.rssi_min_dbm) AS rssi_min_dbm,
    t.ultrasonic_ok_pct,
    t.bh1750_ok_pct,
    t.degraded_pct,
    t.sound_do_stuck_pct,
    COALESCE(c.csi_frames_total, 0) AS csi_frames_total,
    COALESCE(c.csi_dropped_total, 0) AS csi_dropped_total
FROM all_keys k
LEFT JOIN tele_hourly t
  ON k.location = t.location AND k.device_id = t.device_id AND k.hour_start = t.hour_start
LEFT JOIN csi_hourly c
  ON k.location = c.location AND k.device_id = c.device_id AND k.hour_start = c.hour_start
LEFT JOIN lwt_hourly l
  ON k.location = l.location AND k.device_id = l.device_id AND k.hour_start = l.hour_start
ORDER BY k.location, k.device_id, k.hour_start;

-- ============================================================================
-- GOLD 6: Vision Trigger Accuracy & Latency Summary (Phase 4 Ground-Truth Audit)
-- ============================================================================
CREATE OR REPLACE TABLE gold.vision_trigger_accuracy AS
SELECT
    location,
    device_id,
    trigger_source_device,
    trigger_event,
    COUNT(*) AS total_snapshots,
    COUNT(*) FILTER (WHERE person_detected) AS person_confirmed_snapshots,
    COUNT(*) FILTER (WHERE NOT person_detected) AS empty_snapshots,
    ROUND(100.0 * COUNT(*) FILTER (WHERE person_detected) / NULLIF(COUNT(*), 0), 1)
        AS person_confirmation_rate_pct,
    ROUND(AVG(person_count), 2) AS avg_person_count,
    MAX(person_count) AS max_person_count,
    ROUND(AVG(max_person_conf) FILTER (WHERE person_detected), 3) AS avg_person_conf,
    ROUND(MEDIAN(camera_capture_ms), 1) AS capture_p50_ms,
    ROUND(MEDIAN(inference_ms), 1) AS inference_p50_ms,
    ROUND(MEDIAN(total_latency_ms), 1) AS total_latency_p50_ms,
    ROUND(QUANTILE_CONT(total_latency_ms, 0.95), 1) AS total_latency_p95_ms,
    MIN(event_ts) AS first_seen_ts,
    MAX(event_ts) AS last_seen_ts
FROM silver.vision_detections
GROUP BY location, device_id, trigger_source_device, trigger_event
ORDER BY location, device_id, total_snapshots DESC, trigger_event;

-- ============================================================================
-- GOLD 7: Per-Link 1-Minute Wi-Fi CSI Activity & Geometry Rollup (Phase 5)
-- ============================================================================
CREATE OR REPLACE TABLE gold.csi_activity_1m AS
WITH per_min AS (
    SELECT
        location,
        device_id,
        date_trunc('minute', event_ts) AS window_start,
        COUNT(*) AS csi_packets,
        COUNT(*) FILTER (WHERE csi_frames > 0) AS active_rf_packets,
        COALESCE(SUM(csi_frames), 0) AS total_rf_frames,
        COALESCE(SUM(csi_dropped), 0) AS dropped_rf_frames,
        ROUND(
            COALESCE(SUM(csi_frames), 0)
            / GREATEST(1.0, EXTRACT(EPOCH FROM (MAX(event_ts) - MIN(event_ts))) + 0.25),
            1
        ) AS avg_csi_fps,
        ROUND(MEDIAN(instant_delta_med3) FILTER (WHERE csi_frames > 0), 4) AS instant_delta_p50,
        ROUND(QUANTILE_CONT(instant_z, 0.95) FILTER (WHERE csi_frames > 0), 2) AS instant_z_p95,
        ROUND(MAX(instant_z) FILTER (WHERE csi_frames > 0), 2) AS instant_z_max,
        ROUND(QUANTILE_CONT(static_z, 0.95) FILTER (WHERE csi_frames > 0), 2) AS static_z_p95,
        ROUND(100.0 * AVG(CASE WHEN is_csi_motion THEN 1.0 ELSE 0.0 END) FILTER (WHERE csi_frames > 0), 1) AS motion_pct,
        ROUND(
            100.0 * AVG(CASE WHEN csi_geometry_tag = 'DIRECT_LOS_CROSSING' THEN 1.0 ELSE 0.0 END)
            FILTER (WHERE csi_frames > 0),
            1
        ) AS direct_los_pct,
        ROUND(
            100.0 * AVG(CASE WHEN csi_geometry_tag = 'OFF_AXIS_MULTIPATH' THEN 1.0 ELSE 0.0 END)
            FILTER (WHERE csi_frames > 0),
            1
        ) AS off_axis_pct,
        ROUND(
            100.0 * AVG(CASE WHEN csi_geometry_tag = 'STATIONARY_PRESENCE' THEN 1.0 ELSE 0.0 END)
            FILTER (WHERE csi_frames > 0),
            1
        ) AS stationary_pct,
        ROUND(AVG(rssi_dbm) FILTER (WHERE csi_frames > 0), 1) AS rssi_mean_dbm,
        ROUND(
            MAX(rssi_max) FILTER (WHERE csi_frames > 0)
            - MIN(rssi_min) FILTER (WHERE csi_frames > 0),
            1
        ) AS rssi_swing_db,
        ROUND(AVG(subcarrier_std) FILTER (WHERE csi_frames > 0), 3) AS subcarrier_std_mean
    FROM silver.csi_readings
    GROUP BY location, device_id, date_trunc('minute', event_ts)
)
SELECT
    *,
    CASE
        WHEN total_rf_frames = 0 THEN 'NO_CSI_FRAMES'
        WHEN COALESCE(direct_los_pct, 0.0) > 0.0 THEN 'DIRECT_LOS_CROSSING'
        WHEN COALESCE(off_axis_pct, 0.0) > 0.0 THEN 'OFF_AXIS_MULTIPATH'
        WHEN COALESCE(stationary_pct, 0.0) > 0.0 THEN 'STATIONARY_PRESENCE'
        ELSE 'QUIET'
    END AS dominant_geometry,
    CASE
        WHEN total_rf_frames = 0 THEN 'NO_RF_FRAMES'
        WHEN COALESCE(direct_los_pct, 0.0) > 0.0 THEN 'DIRECT_LOS_ACTIVITY'
        WHEN COALESCE(off_axis_pct, 0.0) > 0.0 THEN 'OFF_AXIS_ACTIVITY'
        WHEN COALESCE(stationary_pct, 0.0) > 0.0 THEN 'STATIONARY_PRESENCE'
        ELSE 'QUIET'
    END AS csi_minute_status
FROM per_min
ORDER BY location, device_id, window_start;

-- ============================================================================
-- GOLD 8: Whole-Home Multi-Room 1-Minute Presence Map (Living Room + Bedroom + Bathroom)
-- ============================================================================
CREATE OR REPLACE TABLE gold.room_presence_1m AS
WITH sensor_room AS (
    SELECT
        location,
        window_start,
        MAX(pir_duty_pct) AS pir_duty_pct,
        MAX(near_zone_pct) AS near_zone_pct,
        SUM(real_acoustic_packets) AS real_acoustic_packets,
        BOOL_OR(minute_status IN ('ACTIVE_MULTIMODAL', 'ACTIVE_MOTION')) AS sensor_motion,
        BOOL_OR(minute_status = 'STATIONARY_NEAR') AS sensor_stationary,
        AVG(rssi_mean_dbm) AS sensor_rssi_dbm
    FROM gold.activity_1m
    GROUP BY location, window_start
),
vision_room AS (
    SELECT
        location,
        date_trunc('minute', event_ts) AS window_start,
        COUNT(*) AS vision_checks,
        BOOL_OR(person_detected) AS vision_person_confirmed,
        MAX(person_count) AS vision_max_person_count
    FROM silver.vision_detections
    GROUP BY location, date_trunc('minute', event_ts)
),
csi_room AS (
    SELECT
        location,
        window_start,
        MAX(motion_pct) AS csi_motion_pct,
        MAX(direct_los_pct) AS csi_direct_los_pct,
        MAX(stationary_pct) AS csi_stationary_pct,
        MAX(instant_z_max) AS csi_max_z,
        AVG(rssi_mean_dbm) AS csi_rssi_dbm,
        CASE
            WHEN BOOL_OR(dominant_geometry = 'DIRECT_LOS_CROSSING') THEN 'DIRECT_LOS_CROSSING'
            WHEN BOOL_OR(dominant_geometry = 'OFF_AXIS_MULTIPATH') THEN 'OFF_AXIS_MULTIPATH'
            WHEN BOOL_OR(dominant_geometry = 'STATIONARY_PRESENCE') THEN 'STATIONARY_PRESENCE'
            WHEN BOOL_OR(dominant_geometry = 'QUIET') THEN 'QUIET'
            ELSE 'NO_CSI_FRAMES'
        END AS csi_dominant_geometry
    FROM gold.csi_activity_1m
    GROUP BY location, window_start
),
room_keys AS (
    SELECT location, window_start FROM sensor_room
    UNION
    SELECT location, window_start FROM vision_room
    UNION
    SELECT location, window_start FROM csi_room
)
SELECT
    k.location,
    k.window_start,
    list_filter(
        [
            CASE WHEN COALESCE(s.sensor_motion, FALSE) THEN 'pir' END,
            CASE WHEN COALESCE(s.near_zone_pct, 0.0) >= 10.0 THEN 'ultrasonic' END,
            CASE WHEN COALESCE(s.real_acoustic_packets, 0) > 0 THEN 'acoustic' END,
            CASE WHEN COALESCE(v.vision_person_confirmed, FALSE) THEN 'cam_yolo' END,
            CASE WHEN COALESCE(c.csi_motion_pct, 0.0) > 0.0 OR COALESCE(c.csi_stationary_pct, 0.0) > 0.0
                 THEN 'wifi_csi' END
        ],
        lambda x: x IS NOT NULL
    ) AS active_modalities,
    CASE
        WHEN len(list_filter(
            [
                CASE WHEN COALESCE(s.sensor_motion, FALSE) THEN 'pir' END,
                CASE WHEN COALESCE(s.near_zone_pct, 0.0) >= 10.0 THEN 'ultrasonic' END,
                CASE WHEN COALESCE(s.real_acoustic_packets, 0) > 0 THEN 'acoustic' END,
                CASE WHEN COALESCE(v.vision_person_confirmed, FALSE) THEN 'cam_yolo' END,
                CASE WHEN COALESCE(c.csi_motion_pct, 0.0) > 0.0 OR COALESCE(c.csi_stationary_pct, 0.0) > 0.0
                     THEN 'wifi_csi' END
            ],
            lambda x: x IS NOT NULL
        )) >= 2
            THEN 'CONFIRMED_MULTIMODAL'
        WHEN COALESCE(c.csi_direct_los_pct, 0.0) > 0.0 THEN 'ACTIVE_DIRECT_LOS'
        WHEN COALESCE(s.sensor_motion, FALSE) OR COALESCE(c.csi_motion_pct, 0.0) > 0.0
            THEN 'ACTIVE_MOTION'
        WHEN COALESCE(s.sensor_stationary, FALSE) OR COALESCE(c.csi_stationary_pct, 0.0) > 0.0
            THEN 'STATIONARY_PRESENCE'
        ELSE 'QUIET'
    END AS room_status,
    ROUND(s.pir_duty_pct, 1) AS pir_duty_pct,
    ROUND(s.near_zone_pct, 1) AS near_zone_pct,
    COALESCE(v.vision_person_confirmed, FALSE) AS vision_person_confirmed,
    COALESCE(v.vision_max_person_count, 0) AS vision_max_person_count,
    ROUND(c.csi_motion_pct, 1) AS csi_motion_pct,
    ROUND(c.csi_max_z, 2) AS csi_max_z,
    c.csi_dominant_geometry,
    ROUND(COALESCE(c.csi_rssi_dbm, s.sensor_rssi_dbm), 1) AS rssi_mean_dbm
FROM room_keys k
LEFT JOIN sensor_room s ON k.location = s.location AND k.window_start = s.window_start
LEFT JOIN vision_room v ON k.location = v.location AND k.window_start = v.window_start
LEFT JOIN csi_room c ON k.location = c.location AND k.window_start = c.window_start
ORDER BY k.window_start, k.location;

-- ============================================================================
-- GOLD 9: Phase 6 Whole-Home 1-Second Transparent Rule-Based Fusion Timeline
-- Mirrors data_pipeline/fusion_rules.py (spec v1.0) identically for 100%
-- batch-vs-realtime parity, zero fabricated confidence scores, explicit node
-- availability, lighting-aware camera weighting, and link_topology awareness.
-- ============================================================================
CREATE OR REPLACE TABLE gold.fused_home_timeline AS
WITH active_secs AS (
    SELECT date_trunc('second', sort_ts) AS bucket_ts FROM silver.sensor_readings
    UNION
    SELECT date_trunc('second', event_ts) AS bucket_ts FROM silver.csi_readings
    UNION
    SELECT date_trunc('second', event_ts) AS bucket_ts FROM silver.vision_detections
),
s01_sec AS (
    SELECT
        date_trunc('second', sort_ts) AS bucket_ts,
        BOOL_OR(NOT is_warmup) AS s01_any_non_warmup,
        BOOL_OR(NOT is_warmup AND (COALESCE(pir, FALSE) OR event_type = 'PIR_MOTION_START')) AS s01_pir_raw,
        BOOL_OR(
            NOT is_warmup
            AND (COALESCE(is_near_zone, FALSE) OR distance_filter_tag IN ('STEP_ENTER', 'FAST_CROSSING'))
        ) AS s01_us_raw,
        BOOL_OR(NOT is_warmup AND COALESCE(is_acoustic_real, FALSE)) AS s01_ac_raw,
        BOOL_OR(NOT is_warmup AND event_type = 'LIGHT_CHANGE') AS s01_lux_ev_raw,
        AVG(light_lux) FILTER (WHERE NOT is_warmup AND light_lux IS NOT NULL) AS s01_lux_val
    FROM silver.sensor_readings
    WHERE location = 'livingroom'
    GROUP BY 1
),
csi_lr_sec AS (
    SELECT
        date_trunc('second', event_ts) AS bucket_ts,
        BOOL_OR(baseline_ready AND csi_frames > 0 AND (is_csi_motion OR is_csi_stationary)) AS lr_csi_active_raw
    FROM silver.csi_readings
    WHERE location = 'livingroom'
    GROUP BY 1
),
csi_bed_sec AS (
    SELECT
        date_trunc('second', event_ts) AS bucket_ts,
        BOOL_OR(baseline_ready AND csi_frames > 0) AS bed_ready,
        ANY_VALUE(link_topology) AS bed_topology_raw,
        BOOL_OR(baseline_ready AND csi_frames > 0 AND is_csi_motion) AS bed_motion_raw,
        BOOL_OR(baseline_ready AND csi_frames > 0 AND csi_geometry_tag = 'DIRECT_LOS_CROSSING') AS bed_los_raw,
        BOOL_OR(baseline_ready AND csi_frames > 0 AND is_csi_stationary) AS bed_stat_raw
    FROM silver.csi_readings
    WHERE location = 'bedroom'
    GROUP BY 1
),
csi_bath_sec AS (
    SELECT
        date_trunc('second', event_ts) AS bucket_ts,
        BOOL_OR(baseline_ready AND csi_frames > 0) AS bath_ready,
        ANY_VALUE(link_topology) AS bath_topology_raw,
        BOOL_OR(baseline_ready AND csi_frames > 0 AND is_csi_motion) AS bath_motion_raw,
        BOOL_OR(baseline_ready AND csi_frames > 0 AND csi_geometry_tag = 'DIRECT_LOS_CROSSING') AS bath_los_raw,
        BOOL_OR(baseline_ready AND csi_frames > 0 AND is_csi_stationary) AS bath_stat_raw
    FROM silver.csi_readings
    WHERE location = 'bathroom'
    GROUP BY 1
),
vis_sec AS (
    SELECT
        date_trunc('second', event_ts) AS bucket_ts,
        TRUE AS vis_any,
        BOOL_OR(person_detected) AS vis_person_true,
        BOOL_OR(NOT person_detected) AS vis_person_false,
        MAX(person_count) AS vis_max_count
    FROM silver.vision_detections
    WHERE location = 'livingroom'
    GROUP BY 1
),
cam_lwt AS (
    SELECT
        event_ts AS lwt_ts,
        status AS cam_lwt_status
    FROM silver.device_status
    WHERE location = 'livingroom'
      AND device_id = 'cam01'
    ORDER BY event_ts
),
base_grid AS (
    SELECT
        a.bucket_ts,
        s.s01_any_non_warmup,
        s.s01_pir_raw,
        s.s01_us_raw,
        s.s01_ac_raw,
        s.s01_lux_ev_raw,
        s.s01_lux_val,
        clr.lr_csi_active_raw,
        cb.bed_ready,
        cb.bed_topology_raw,
        cb.bed_motion_raw,
        cb.bed_los_raw,
        cb.bed_stat_raw,
        ct.bath_ready,
        ct.bath_topology_raw,
        ct.bath_motion_raw,
        ct.bath_los_raw,
        ct.bath_stat_raw,
        v.vis_any,
        v.vis_person_true,
        v.vis_person_false,
        v.vis_max_count,
        (l.cam_lwt_status = 'online'
         AND EXTRACT(EPOCH FROM (a.bucket_ts - l.lwt_ts)) <= 21600.0) AS cam_lwt_online
    FROM active_secs a
    LEFT JOIN s01_sec s ON a.bucket_ts = s.bucket_ts
    LEFT JOIN csi_lr_sec clr ON a.bucket_ts = clr.bucket_ts
    LEFT JOIN csi_bed_sec cb ON a.bucket_ts = cb.bucket_ts
    LEFT JOIN csi_bath_sec ct ON a.bucket_ts = ct.bucket_ts
    LEFT JOIN vis_sec v ON a.bucket_ts = v.bucket_ts
    ASOF LEFT JOIN cam_lwt l ON a.bucket_ts >= l.lwt_ts
),
causal_windows AS (
    SELECT
        *,
        MAX(CASE WHEN s01_any_non_warmup THEN bucket_ts END) OVER (
            ORDER BY bucket_ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS last_s01_ts,
        MAX(CASE WHEN s01_pir_raw THEN bucket_ts END) OVER (
            ORDER BY bucket_ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS last_lr_pir_ts,
        MAX(CASE WHEN s01_us_raw THEN bucket_ts END) OVER (
            ORDER BY bucket_ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS last_lr_us_ts,
        LAST_VALUE(s01_lux_val IGNORE NULLS) OVER (
            ORDER BY bucket_ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS last_s01_lux,
        MAX(CASE WHEN bed_ready THEN bucket_ts END) OVER (
            ORDER BY bucket_ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS last_bed_ts,
        LAST_VALUE(bed_topology_raw IGNORE NULLS) OVER (
            ORDER BY bucket_ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS last_bed_topology,
        MAX(CASE WHEN bed_motion_raw THEN bucket_ts END) OVER (
            ORDER BY bucket_ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS last_bed_motion_ts,
        MAX(CASE WHEN bath_ready THEN bucket_ts END) OVER (
            ORDER BY bucket_ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS last_bath_ts,
        LAST_VALUE(bath_topology_raw IGNORE NULLS) OVER (
            ORDER BY bucket_ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS last_bath_topology,
        MAX(CASE WHEN bath_motion_raw THEN bucket_ts END) OVER (
            ORDER BY bucket_ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS last_bath_motion_ts,
        MAX(CASE WHEN vis_any THEN bucket_ts END) OVER (
            ORDER BY bucket_ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS last_vis_any_ts,
        MAX(CASE WHEN vis_person_true THEN bucket_ts END) OVER (
            ORDER BY bucket_ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS last_vis_person_ts,
        MAX(CASE WHEN vis_person_false THEN bucket_ts END) OVER (
            ORDER BY bucket_ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS last_vis_false_ts,
        MAX(CASE WHEN vis_person_true THEN vis_max_count ELSE 0 END) OVER (
            ORDER BY bucket_ts RANGE BETWEEN INTERVAL '5 SECONDS' PRECEDING AND CURRENT ROW
        ) AS vis_max_count_5s
    FROM base_grid
),
normalized AS (
    SELECT
        bucket_ts,
        (last_s01_ts IS NOT NULL AND EXTRACT(EPOCH FROM (bucket_ts - last_s01_ts)) <= 5.0) AS lr_online,
        (COALESCE(cam_lwt_online, FALSE)
         OR (last_vis_any_ts IS NOT NULL AND EXTRACT(EPOCH FROM (bucket_ts - last_vis_any_ts)) <= 10.0)) AS cam_online,
        (last_bed_ts IS NOT NULL AND EXTRACT(EPOCH FROM (bucket_ts - last_bed_ts)) <= 3.0) AS bed_online,
        (last_bath_ts IS NOT NULL AND EXTRACT(EPOCH FROM (bucket_ts - last_bath_ts)) <= 3.0) AS bath_online,

        -- Living room causal sensor signals
        (last_s01_ts IS NOT NULL AND EXTRACT(EPOCH FROM (bucket_ts - last_s01_ts)) <= 5.0
         AND last_lr_pir_ts IS NOT NULL AND EXTRACT(EPOCH FROM (bucket_ts - last_lr_pir_ts)) <= 2.0) AS lr_pir,
        (last_s01_ts IS NOT NULL AND EXTRACT(EPOCH FROM (bucket_ts - last_s01_ts)) <= 5.0
         AND CASE
                 WHEN COALESCE(s01_any_non_warmup, FALSE) THEN COALESCE(s01_us_raw, FALSE)
                 ELSE (last_lr_us_ts IS NOT NULL AND EXTRACT(EPOCH FROM (bucket_ts - last_lr_us_ts)) <= 2.0)
             END) AS lr_ultrasonic_near,
        (last_s01_ts IS NOT NULL AND EXTRACT(EPOCH FROM (bucket_ts - last_s01_ts)) <= 5.0
         AND COALESCE(s01_ac_raw, FALSE)) AS lr_acoustic_real,
        (last_s01_ts IS NOT NULL AND EXTRACT(EPOCH FROM (bucket_ts - last_s01_ts)) <= 5.0
         AND COALESCE(s01_lux_ev_raw, FALSE)) AS lr_lux_change,
        CASE
            WHEN last_s01_ts IS NOT NULL AND EXTRACT(EPOCH FROM (bucket_ts - last_s01_ts)) <= 5.0
                 AND last_s01_lux IS NOT NULL
                THEN ROUND(last_s01_lux, 1)
            ELSE NULL
        END AS lr_light_lux,
        COALESCE(lr_csi_active_raw, FALSE) AS lr_csi_active,

        -- Vision causal 5 s lookback (asymmetric confirmatory)
        (last_vis_person_ts IS NOT NULL AND EXTRACT(EPOCH FROM (bucket_ts - last_vis_person_ts)) <= 5.0) AS cam_person_confirmed,
        (NOT (last_vis_person_ts IS NOT NULL AND EXTRACT(EPOCH FROM (bucket_ts - last_vis_person_ts)) <= 5.0)
         AND last_vis_false_ts IS NOT NULL AND EXTRACT(EPOCH FROM (bucket_ts - last_vis_false_ts)) <= 5.0) AS cam_checked_no_person,
        CASE
            WHEN last_vis_person_ts IS NOT NULL AND EXTRACT(EPOCH FROM (bucket_ts - last_vis_person_ts)) <= 5.0
                THEN GREATEST(1, COALESCE(vis_max_count_5s, 1))
            ELSE 0
        END AS cam_person_count,

        -- Bedroom CSI
        COALESCE(bed_topology_raw, last_bed_topology, 'router_anchored') AS bed_topology,
        (last_bed_ts IS NOT NULL AND EXTRACT(EPOCH FROM (bucket_ts - last_bed_ts)) <= 3.0
         AND COALESCE(bed_motion_raw, FALSE)) AS bed_motion,
        (last_bed_ts IS NOT NULL AND EXTRACT(EPOCH FROM (bucket_ts - last_bed_ts)) <= 3.0
         AND last_bed_motion_ts IS NOT NULL AND EXTRACT(EPOCH FROM (bucket_ts - last_bed_motion_ts)) <= 1.0) AS bed_motion_recent_1s,
        (last_bed_ts IS NOT NULL AND EXTRACT(EPOCH FROM (bucket_ts - last_bed_ts)) <= 3.0
         AND COALESCE(bed_motion_raw, FALSE) AND COALESCE(bed_los_raw, FALSE)) AS bed_direct_los,
        (last_bed_ts IS NOT NULL AND EXTRACT(EPOCH FROM (bucket_ts - last_bed_ts)) <= 3.0
         AND NOT COALESCE(bed_motion_raw, FALSE) AND COALESCE(bed_stat_raw, FALSE)) AS bed_stationary,

        -- Bathroom CSI
        COALESCE(bath_topology_raw, last_bath_topology, 'router_anchored') AS bath_topology,
        (last_bath_ts IS NOT NULL AND EXTRACT(EPOCH FROM (bucket_ts - last_bath_ts)) <= 3.0
         AND COALESCE(bath_motion_raw, FALSE)) AS bath_motion,
        (last_bath_ts IS NOT NULL AND EXTRACT(EPOCH FROM (bucket_ts - last_bath_ts)) <= 3.0
         AND last_bath_motion_ts IS NOT NULL AND EXTRACT(EPOCH FROM (bucket_ts - last_bath_motion_ts)) <= 1.0) AS bath_motion_recent_1s,
        (last_bath_ts IS NOT NULL AND EXTRACT(EPOCH FROM (bucket_ts - last_bath_ts)) <= 3.0
         AND COALESCE(bath_motion_raw, FALSE) AND COALESCE(bath_los_raw, FALSE)) AS bath_direct_los,
        (last_bath_ts IS NOT NULL AND EXTRACT(EPOCH FROM (bucket_ts - last_bath_ts)) <= 3.0
         AND NOT COALESCE(bath_motion_raw, FALSE) AND COALESCE(bath_stat_raw, FALSE)) AS bath_stationary
    FROM causal_windows
),
with_clean_entry_mark AS (
    SELECT
        *,
        (bed_motion AND (
            bed_topology != 'router_anchored'
            OR (NOT lr_pir AND NOT lr_ultrasonic_near AND NOT cam_person_confirmed
                AND NOT lr_csi_active AND NOT bath_motion_recent_1s)
        )) AS is_bed_clean_entry,
        (bath_motion AND (
            bath_topology != 'router_anchored'
            OR (NOT lr_pir AND NOT lr_ultrasonic_near AND NOT cam_person_confirmed
                AND NOT lr_csi_active AND NOT bed_motion_recent_1s)
        )) AS is_bath_clean_entry
    FROM normalized
),
with_clean_entry AS (
    SELECT
        *,
        MAX(CASE WHEN is_bed_clean_entry THEN bucket_ts END) OVER (
            ORDER BY bucket_ts ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
        ) AS last_bed_clean_entry_ts,
        MAX(CASE WHEN is_bath_clean_entry THEN bucket_ts END) OVER (
            ORDER BY bucket_ts ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
        ) AS last_bath_clean_entry_ts
    FROM with_clean_entry_mark
),
derived AS (
    SELECT
        *,
        (last_bed_clean_entry_ts IS NOT NULL
         AND EXTRACT(EPOCH FROM (bucket_ts - last_bed_clean_entry_ts)) BETWEEN 1.0 AND 30.0) AS bed_clean_entry_30s,
        (last_bath_clean_entry_ts IS NOT NULL
         AND EXTRACT(EPOCH FROM (bucket_ts - last_bath_clean_entry_ts)) BETWEEN 1.0 AND 30.0) AS bath_clean_entry_30s,
        CASE
            WHEN lr_light_lux IS NULL THEN 'UNKNOWN'
            WHEN lr_light_lux < 5.0 THEN 'PITCH_DARK'
            WHEN lr_light_lux < 20.0 THEN 'DIM'
            WHEN lr_light_lux < 80.0 THEN 'MODERATE'
            ELSE 'LIT'
        END AS lighting_regime,
        (bed_topology = 'router_anchored') AS bed_router,
        (bath_topology = 'router_anchored') AS bath_router
    FROM with_clean_entry
),
flags AS (
    SELECT
        *,
        (NOT cam_online OR lighting_regime IN ('PITCH_DARK', 'DIM')) AS vision_context_degraded,
        (CAST(lr_pir AS INTEGER) + CAST(lr_ultrasonic_near AS INTEGER)
         + CAST(lr_acoustic_real AS INTEGER) + CAST(lr_csi_active AS INTEGER)) AS lr_non_vision_count,
        (cam_person_confirmed OR lr_pir OR lr_ultrasonic_near OR lr_csi_active) AS lr_strong_present,
        (bed_motion OR bed_stationary) AS bed_active,
        (bath_motion OR bath_stationary) AS bath_active,
        (bed_router AND (bed_motion OR bed_stationary)) AS bed_bleed,
        (bath_router AND (bath_motion OR bath_stationary)) AS bath_bleed,
        ((NOT bed_router) AND (bed_motion OR bed_stationary)) AS bed_local_active,
        ((NOT bath_router) AND (bath_motion OR bath_stationary)) AS bath_local_active,
        (bed_router AND bath_router AND (
            (bed_motion AND (bath_motion OR bath_motion_recent_1s))
            OR (bath_motion AND (bed_motion OR bed_motion_recent_1s))
        )) AS both_router_motion,
        (bed_motion AND (NOT bath_motion OR ((NOT bed_router) AND bath_router))) AS bed_motion_priority,
        (bed_stationary AND ((NOT bed_router) OR bed_clean_entry_30s)) AS bed_stat_held,
        (bath_stationary AND ((NOT bath_router) OR bath_clean_entry_30s)) AS bath_stat_held
    FROM derived
),
tagged AS (
    SELECT
        *,
        (CAST(lr_strong_present AS INTEGER) + CAST(bed_local_active AS INTEGER) + CAST(bath_local_active AS INTEGER)) AS local_room_count,
        (bath_motion AND NOT bed_motion_priority) AS bath_motion_priority,
        list_filter(
            [
                CASE WHEN lr_online THEN 'livingroom:pir' END,
                CASE WHEN lr_online THEN 'livingroom:ultrasonic' END,
                CASE WHEN lr_online THEN 'livingroom:acoustic' END,
                CASE WHEN lr_online THEN 'livingroom:lux' END,
                CASE WHEN cam_online AND vision_context_degraded THEN 'livingroom:cam_yolo_degraded'
                     WHEN cam_online THEN 'livingroom:cam_yolo' END,
                CASE WHEN bed_online AND bed_router THEN 'bedroom:csi_router'
                     WHEN bed_online THEN 'bedroom:csi_local' END,
                CASE WHEN bath_online AND bath_router THEN 'bathroom:csi_router'
                     WHEN bath_online THEN 'bathroom:csi_local' END
            ],
            lambda x: x IS NOT NULL
        ) AS available_modalities,
        list_filter(
            [
                CASE WHEN cam_person_confirmed THEN 'livingroom:cam_yolo' END,
                CASE WHEN lr_pir THEN 'livingroom:pir' END,
                CASE WHEN lr_ultrasonic_near THEN 'livingroom:ultrasonic' END,
                CASE WHEN lr_acoustic_real THEN 'livingroom:acoustic' END,
                CASE WHEN lr_csi_active THEN 'livingroom:wifi_csi' END
            ],
            lambda x: x IS NOT NULL
        ) AS lr_active_modalities,
        list_filter(
            [
                CASE WHEN bed_bleed AND bed_motion THEN 'bedroom:csi_router_motion_bleed'
                     WHEN bed_bleed THEN 'bedroom:csi_router_stationary_bleed' END,
                CASE WHEN bath_bleed AND bath_motion THEN 'bathroom:csi_router_motion_bleed'
                     WHEN bath_bleed THEN 'bathroom:csi_router_stationary_bleed' END
            ],
            lambda x: x IS NOT NULL
        ) AS router_bleed_conflicts,
        list_filter(
            [
                CASE WHEN cam_checked_no_person AND NOT cam_person_confirmed AND NOT vision_context_degraded
                     THEN 'livingroom:cam_yolo_negative' END
            ],
            lambda x: x IS NOT NULL
        ) AS vision_neg_conflict,
        CASE
            WHEN bed_motion AND bed_router AND bed_direct_los THEN 'bedroom:csi_router_direct_los'
            WHEN bed_motion AND bed_router THEN 'bedroom:csi_router_motion'
            WHEN bed_motion AND bed_direct_los THEN 'bedroom:csi_local_direct_los'
            WHEN bed_motion THEN 'bedroom:csi_local_motion'
            WHEN bed_router THEN 'bedroom:csi_router_stationary'
            ELSE 'bedroom:csi_local_stationary'
        END AS bed_csi_tag,
        CASE
            WHEN bath_motion AND bath_router AND bath_direct_los THEN 'bathroom:csi_router_direct_los'
            WHEN bath_motion AND bath_router THEN 'bathroom:csi_router_motion'
            WHEN bath_motion AND bath_direct_los THEN 'bathroom:csi_local_direct_los'
            WHEN bath_motion THEN 'bathroom:csi_local_motion'
            WHEN bath_router THEN 'bathroom:csi_router_stationary'
            ELSE 'bathroom:csi_local_stationary'
        END AS bath_csi_tag
    FROM flags
),
decided AS (
    SELECT
        *,
        CASE
            WHEN NOT (lr_online OR cam_online OR bed_online OR bath_online) THEN 'R0_NO_HEALTHY_SENSORS'
            WHEN local_room_count >= 2 THEN 'R1_MULTI_ROOM_LOCAL_CONCURRENT'
            WHEN cam_person_confirmed THEN 'R1_LR_VISION_CONFIRMED'
            WHEN lr_non_vision_count >= 2 THEN 'R2_LR_MULTIMODAL'
            WHEN both_router_motion THEN 'R3_SHARED_ROUTER_APEX'
            WHEN lr_pir AND (bed_bleed OR bath_bleed) THEN 'R4b_LR_PIR_SUPPRESSES_CSI_BLEED'
            WHEN lr_pir THEN 'R4_LR_PIR_PRIORITY'
            WHEN (lr_ultrasonic_near OR lr_csi_active) AND (bed_bleed OR bath_bleed) THEN 'R5b_LR_STATIONARY_SUPPRESSES_CSI_BLEED'
            WHEN (lr_ultrasonic_near OR lr_csi_active) THEN 'R5_LR_STATIONARY_NEAR'
            WHEN bed_motion_priority THEN 'R6_BEDROOM_CSI_MOTION'
            WHEN bath_motion_priority THEN 'R7_BATHROOM_CSI_MOTION'
            WHEN bed_stat_held AND NOT bath_stat_held THEN 'R8a_BEDROOM_CSI_STATIONARY_HOLD'
            WHEN bath_stat_held AND NOT bed_stat_held THEN 'R8b_BATHROOM_CSI_STATIONARY_HOLD'
            WHEN bed_stationary OR bath_stationary THEN 'R8c_CSI_STATIC_DRIFT_CANDIDATE'
            WHEN lr_acoustic_real OR lr_lux_change THEN 'R9_AMBIENT_OR_ACOUSTIC_ONLY'
            ELSE 'R10_ALL_ONLINE_QUIET'
        END AS decision_rule
    FROM tagged
)
SELECT
    bucket_ts,
    '1.0' AS spec_version,
    CASE decision_rule
        WHEN 'R0_NO_HEALTHY_SENSORS' THEN 'unknown'
        WHEN 'R1_MULTI_ROOM_LOCAL_CONCURRENT' THEN 'multi_room'
        WHEN 'R1_LR_VISION_CONFIRMED' THEN 'livingroom'
        WHEN 'R2_LR_MULTIMODAL' THEN 'livingroom'
        WHEN 'R3_SHARED_ROUTER_APEX' THEN 'livingroom_router_zone'
        WHEN 'R4b_LR_PIR_SUPPRESSES_CSI_BLEED' THEN 'livingroom'
        WHEN 'R4_LR_PIR_PRIORITY' THEN 'livingroom'
        WHEN 'R5b_LR_STATIONARY_SUPPRESSES_CSI_BLEED' THEN 'livingroom'
        WHEN 'R5_LR_STATIONARY_NEAR' THEN 'livingroom'
        WHEN 'R6_BEDROOM_CSI_MOTION' THEN 'bedroom'
        WHEN 'R7_BATHROOM_CSI_MOTION' THEN 'bathroom'
        WHEN 'R8a_BEDROOM_CSI_STATIONARY_HOLD' THEN 'bedroom'
        WHEN 'R8b_BATHROOM_CSI_STATIONARY_HOLD' THEN 'bathroom'
        WHEN 'R8c_CSI_STATIC_DRIFT_CANDIDATE' THEN 'ambiguous'
        WHEN 'R9_AMBIENT_OR_ACOUSTIC_ONLY' THEN 'livingroom'
        ELSE 'none'
    END AS dominant_room,
    CASE decision_rule
        WHEN 'R0_NO_HEALTHY_SENSORS' THEN 'NO_DATA'
        WHEN 'R1_MULTI_ROOM_LOCAL_CONCURRENT' THEN 'OCCUPIED_MULTI_ROOM'
        WHEN 'R1_LR_VISION_CONFIRMED' THEN 'OCCUPIED_CONFIRMED'
        WHEN 'R2_LR_MULTIMODAL' THEN CASE WHEN lr_pir THEN 'OCCUPIED_ACTIVE' ELSE 'OCCUPIED_STATIONARY' END
        WHEN 'R3_SHARED_ROUTER_APEX' THEN 'ACTIVE_CORRIDOR_APEX'
        WHEN 'R4b_LR_PIR_SUPPRESSES_CSI_BLEED' THEN 'OCCUPIED_MOTION'
        WHEN 'R4_LR_PIR_PRIORITY' THEN 'OCCUPIED_MOTION'
        WHEN 'R5b_LR_STATIONARY_SUPPRESSES_CSI_BLEED' THEN 'OCCUPIED_STATIONARY'
        WHEN 'R5_LR_STATIONARY_NEAR' THEN 'OCCUPIED_STATIONARY'
        WHEN 'R6_BEDROOM_CSI_MOTION' THEN CASE WHEN bed_direct_los THEN 'OCCUPIED_MOTION_LOS' ELSE 'OCCUPIED_MOTION' END
        WHEN 'R7_BATHROOM_CSI_MOTION' THEN CASE WHEN bath_direct_los THEN 'OCCUPIED_MOTION_LOS' ELSE 'OCCUPIED_MOTION' END
        WHEN 'R8a_BEDROOM_CSI_STATIONARY_HOLD' THEN 'OCCUPIED_STATIONARY'
        WHEN 'R8b_BATHROOM_CSI_STATIONARY_HOLD' THEN 'OCCUPIED_STATIONARY'
        WHEN 'R8c_CSI_STATIC_DRIFT_CANDIDATE' THEN 'CSI_STATIC_DRIFT_CANDIDATE'
        WHEN 'R9_AMBIENT_OR_ACOUSTIC_ONLY' THEN 'AMBIENT_CANDIDATE'
        ELSE 'QUIET'
    END AS fusion_state,
    CASE decision_rule
        WHEN 'R0_NO_HEALTHY_SENSORS' THEN 'NO_SENSORS_ONLINE'
        WHEN 'R1_MULTI_ROOM_LOCAL_CONCURRENT' THEN 'CORROBORATED_MULTIMODAL'
        WHEN 'R1_LR_VISION_CONFIRMED' THEN CASE WHEN lr_non_vision_count >= 1 THEN 'CORROBORATED_MULTIMODAL' ELSE 'STRONG_SINGLE_MODALITY' END
        WHEN 'R2_LR_MULTIMODAL' THEN 'CORROBORATED_MULTIMODAL'
        WHEN 'R3_SHARED_ROUTER_APEX' THEN CASE WHEN (lr_strong_present OR lr_non_vision_count >= 1) THEN 'CORROBORATED_MULTIMODAL' ELSE 'STRONG_SINGLE_MODALITY' END
        WHEN 'R4b_LR_PIR_SUPPRESSES_CSI_BLEED' THEN 'STRONG_SINGLE_MODALITY'
        WHEN 'R4_LR_PIR_PRIORITY' THEN 'STRONG_SINGLE_MODALITY'
        WHEN 'R5b_LR_STATIONARY_SUPPRESSES_CSI_BLEED' THEN 'STRONG_SINGLE_MODALITY'
        WHEN 'R5_LR_STATIONARY_NEAR' THEN 'STRONG_SINGLE_MODALITY'
        WHEN 'R6_BEDROOM_CSI_MOTION' THEN CASE WHEN (NOT bed_router OR lr_online) THEN 'STRONG_SINGLE_MODALITY' ELSE 'WEAK_OR_AMBIGUOUS' END
        WHEN 'R7_BATHROOM_CSI_MOTION' THEN CASE WHEN (NOT bath_router OR lr_online) THEN 'STRONG_SINGLE_MODALITY' ELSE 'WEAK_OR_AMBIGUOUS' END
        WHEN 'R8a_BEDROOM_CSI_STATIONARY_HOLD' THEN CASE WHEN NOT bed_router THEN 'STRONG_SINGLE_MODALITY' ELSE 'WEAK_OR_AMBIGUOUS' END
        WHEN 'R8b_BATHROOM_CSI_STATIONARY_HOLD' THEN CASE WHEN NOT bath_router THEN 'STRONG_SINGLE_MODALITY' ELSE 'WEAK_OR_AMBIGUOUS' END
        WHEN 'R8c_CSI_STATIC_DRIFT_CANDIDATE' THEN 'WEAK_OR_AMBIGUOUS'
        WHEN 'R9_AMBIENT_OR_ACOUSTIC_ONLY' THEN 'WEAK_OR_AMBIGUOUS'
        ELSE 'QUIET'
    END AS evidence_tier,
    decision_rule,
    lighting_regime,
    vision_context_degraded,
    available_modalities,
    CASE decision_rule
        WHEN 'R0_NO_HEALTHY_SENSORS' THEN CAST([] AS VARCHAR[])
        WHEN 'R1_MULTI_ROOM_LOCAL_CONCURRENT' THEN list_concat(
            lr_active_modalities,
            list_filter(
                [
                    CASE WHEN bed_local_active THEN bed_csi_tag END,
                    CASE WHEN bath_local_active THEN bath_csi_tag END
                ],
                lambda x: x IS NOT NULL
            )
        )
        WHEN 'R1_LR_VISION_CONFIRMED' THEN lr_active_modalities
        WHEN 'R2_LR_MULTIMODAL' THEN lr_active_modalities
        WHEN 'R3_SHARED_ROUTER_APEX' THEN list_concat(
            lr_active_modalities,
            [
                CASE WHEN bed_direct_los THEN 'bedroom:csi_router_direct_los' ELSE 'bedroom:csi_router_motion' END,
                CASE WHEN bath_direct_los THEN 'bathroom:csi_router_direct_los' ELSE 'bathroom:csi_router_motion' END
            ]
        )
        WHEN 'R4b_LR_PIR_SUPPRESSES_CSI_BLEED' THEN lr_active_modalities
        WHEN 'R4_LR_PIR_PRIORITY' THEN lr_active_modalities
        WHEN 'R5b_LR_STATIONARY_SUPPRESSES_CSI_BLEED' THEN lr_active_modalities
        WHEN 'R5_LR_STATIONARY_NEAR' THEN lr_active_modalities
        WHEN 'R6_BEDROOM_CSI_MOTION' THEN [bed_csi_tag]
        WHEN 'R7_BATHROOM_CSI_MOTION' THEN [bath_csi_tag]
        WHEN 'R8a_BEDROOM_CSI_STATIONARY_HOLD' THEN [bed_csi_tag]
        WHEN 'R8b_BATHROOM_CSI_STATIONARY_HOLD' THEN [bath_csi_tag]
        WHEN 'R8c_CSI_STATIC_DRIFT_CANDIDATE' THEN list_filter(
            [
                CASE WHEN bed_stationary THEN bed_csi_tag END,
                CASE WHEN bath_stationary THEN bath_csi_tag END
            ],
            lambda x: x IS NOT NULL
        )
        WHEN 'R9_AMBIENT_OR_ACOUSTIC_ONLY' THEN list_filter(
            [
                CASE WHEN lr_acoustic_real THEN 'livingroom:acoustic' END,
                CASE WHEN lr_lux_change THEN 'livingroom:lux_change' END
            ],
            lambda x: x IS NOT NULL
        )
        ELSE CAST([] AS VARCHAR[])
    END AS supporting_modalities,
    CASE decision_rule
        WHEN 'R0_NO_HEALTHY_SENSORS' THEN CAST([] AS VARCHAR[])
        WHEN 'R1_MULTI_ROOM_LOCAL_CONCURRENT' THEN router_bleed_conflicts
        WHEN 'R1_LR_VISION_CONFIRMED' THEN router_bleed_conflicts
        WHEN 'R2_LR_MULTIMODAL' THEN list_concat(router_bleed_conflicts, vision_neg_conflict)
        WHEN 'R3_SHARED_ROUTER_APEX' THEN vision_neg_conflict
        WHEN 'R4b_LR_PIR_SUPPRESSES_CSI_BLEED' THEN list_concat(router_bleed_conflicts, vision_neg_conflict)
        WHEN 'R4_LR_PIR_PRIORITY' THEN vision_neg_conflict
        WHEN 'R5b_LR_STATIONARY_SUPPRESSES_CSI_BLEED' THEN list_concat(router_bleed_conflicts, vision_neg_conflict)
        WHEN 'R5_LR_STATIONARY_NEAR' THEN vision_neg_conflict
        WHEN 'R6_BEDROOM_CSI_MOTION' THEN list_filter(
            [
                CASE WHEN bed_router AND NOT lr_online THEN 'livingroom:sensor01_offline_corridor_unverified' END,
                CASE WHEN bath_bleed AND bath_motion THEN 'bathroom:csi_router_motion_bleed'
                     WHEN bath_bleed THEN 'bathroom:csi_router_stationary_bleed' END
            ],
            lambda x: x IS NOT NULL
        )
        WHEN 'R7_BATHROOM_CSI_MOTION' THEN list_filter(
            [
                CASE WHEN bath_router AND NOT lr_online THEN 'livingroom:sensor01_offline_corridor_unverified' END,
                CASE WHEN bed_bleed AND bed_motion THEN 'bedroom:csi_router_motion_bleed'
                     WHEN bed_bleed THEN 'bedroom:csi_router_stationary_bleed' END
            ],
            lambda x: x IS NOT NULL
        )
        WHEN 'R8a_BEDROOM_CSI_STATIONARY_HOLD' THEN list_filter(
            [CASE WHEN bath_stationary THEN 'bathroom:csi_stationary_overlap' END],
            lambda x: x IS NOT NULL
        )
        WHEN 'R8b_BATHROOM_CSI_STATIONARY_HOLD' THEN list_filter(
            [CASE WHEN bed_stationary THEN 'bedroom:csi_stationary_overlap' END],
            lambda x: x IS NOT NULL
        )
        WHEN 'R8c_CSI_STATIC_DRIFT_CANDIDATE' THEN ['csi:uncorroborated_static_drift']
        WHEN 'R9_AMBIENT_OR_ACOUSTIC_ONLY' THEN vision_neg_conflict
        ELSE CAST([] AS VARCHAR[])
    END AS conflicting_modalities,
    CASE decision_rule
        WHEN 'R1_MULTI_ROOM_LOCAL_CONCURRENT' THEN len(router_bleed_conflicts) > 0
        WHEN 'R1_LR_VISION_CONFIRMED' THEN len(router_bleed_conflicts) > 0
        WHEN 'R2_LR_MULTIMODAL' THEN len(router_bleed_conflicts) > 0
        WHEN 'R3_SHARED_ROUTER_APEX' THEN TRUE
        WHEN 'R4b_LR_PIR_SUPPRESSES_CSI_BLEED' THEN TRUE
        WHEN 'R5b_LR_STATIONARY_SUPPRESSES_CSI_BLEED' THEN TRUE
        WHEN 'R6_BEDROOM_CSI_MOTION' THEN bath_bleed
        WHEN 'R7_BATHROOM_CSI_MOTION' THEN bed_bleed
        ELSE FALSE
    END AS corridor_bleed_suppressed,
    (decision_rule = 'R3_SHARED_ROUTER_APEX') AS shared_router_apex,

    -- Normalized causal input snapshot (enables 100% auditability & SQL-vs-Python parity testing)
    lr_online,
    cam_online,
    bed_online,
    bath_online,
    lr_pir,
    lr_ultrasonic_near,
    lr_acoustic_real,
    lr_lux_change,
    lr_light_lux,
    lr_csi_active,
    cam_person_confirmed,
    cam_checked_no_person,
    cam_person_count,
    bed_topology,
    bed_motion,
    bed_motion_recent_1s,
    bed_direct_los,
    bed_stationary,
    bed_clean_entry_30s,
    bath_topology,
    bath_motion,
    bath_motion_recent_1s,
    bath_direct_los,
    bath_stationary,
    bath_clean_entry_30s
FROM decided
ORDER BY bucket_ts;

-- ============================================================================
-- GOLD 10: Stitched Whole-Home Fused Room Episodes (10 s Same-Room Grace)
-- ============================================================================
CREATE OR REPLACE TABLE gold.fused_room_episodes AS
WITH active_rows AS (
    SELECT
        bucket_ts,
        dominant_room,
        fusion_state,
        evidence_tier,
        decision_rule,
        lighting_regime,
        cam_person_confirmed,
        corridor_bleed_suppressed,
        supporting_modalities,
        conflicting_modalities
    FROM gold.fused_home_timeline
    WHERE dominant_room NOT IN ('none', 'unknown')
),
boundaries AS (
    SELECT
        *,
        CASE
            WHEN LAG(bucket_ts) OVER (ORDER BY bucket_ts) IS NULL THEN 1
            WHEN dominant_room IS DISTINCT FROM LAG(dominant_room) OVER (ORDER BY bucket_ts) THEN 1
            WHEN EXTRACT(EPOCH FROM (bucket_ts - LAG(bucket_ts) OVER (ORDER BY bucket_ts))) > 10.0 THEN 1
            ELSE 0
        END AS is_new_episode
    FROM active_rows
),
numbered AS (
    SELECT
        *,
        SUM(is_new_episode) OVER (ORDER BY bucket_ts) AS episode_id
    FROM boundaries
),
agg AS (
    SELECT
        episode_id,
        ANY_VALUE(dominant_room) AS dominant_room,
        MIN(bucket_ts) AS episode_start,
        MAX(bucket_ts) AS episode_end,
        ROUND(GREATEST(1.0, EXTRACT(EPOCH FROM (MAX(bucket_ts) - MIN(bucket_ts))) + 1.0), 1) AS duration_s,
        COUNT(*) AS active_seconds,
        MODE(fusion_state) AS dominant_state,
        CASE
            WHEN BOOL_OR(evidence_tier = 'CORROBORATED_MULTIMODAL') THEN 'CORROBORATED_MULTIMODAL'
            WHEN BOOL_OR(evidence_tier = 'STRONG_SINGLE_MODALITY') THEN 'STRONG_SINGLE_MODALITY'
            ELSE 'WEAK_OR_AMBIGUOUS'
        END AS peak_evidence_tier,
        MODE(lighting_regime) AS lighting_regime,
        COUNT(*) FILTER (WHERE cam_person_confirmed) AS vision_confirmed_seconds,
        COUNT(*) FILTER (WHERE corridor_bleed_suppressed) AS corridor_bleed_suppressed_seconds,
        list_sort(list_distinct(list(decision_rule))) AS rules_fired,
        list_sort(list_distinct(flatten(list(supporting_modalities)))) AS supporting_modalities_union,
        list_sort(list_distinct(flatten(list(conflicting_modalities)))) AS conflicting_modalities_union
    FROM numbered
    GROUP BY episode_id
)
SELECT
    episode_id,
    dominant_room,
    LAG(dominant_room) OVER (ORDER BY episode_id) AS prev_room,
    ROUND(
        EXTRACT(EPOCH FROM (episode_start - LAG(episode_end) OVER (ORDER BY episode_id))),
        1
    ) AS transition_gap_s,
    episode_start,
    episode_end,
    duration_s,
    active_seconds,
    dominant_state,
    peak_evidence_tier,
    lighting_regime,
    vision_confirmed_seconds,
    corridor_bleed_suppressed_seconds,
    rules_fired,
    supporting_modalities_union,
    conflicting_modalities_union
FROM agg
ORDER BY episode_id;

-- ============================================================================
-- GOLD 11: Phase 6 Single-Modality vs. Fused Rule-Based Ablation Summary
-- Honest operational comparison across slices (zero fabricated accuracy scores;
-- bridges directly to labeled walk-tests & Phase 7 ML evaluation).
-- ============================================================================
CREATE OR REPLACE TABLE gold.fusion_ablation_summary AS
WITH base AS (
    SELECT
        bucket_ts,
        lr_online,
        cam_online,
        bed_online,
        bath_online,
        lighting_regime,
        lr_pir,
        lr_ultrasonic_near,
        lr_acoustic_real,
        lr_lux_change,
        lr_csi_active,
        cam_person_confirmed,
        (bed_motion OR bed_stationary) AS bed_csi_active,
        (bath_motion OR bath_stationary) AS bath_csi_active,
        (lr_pir OR lr_ultrasonic_near OR lr_acoustic_real OR lr_csi_active OR cam_person_confirmed) AS lr_any_active,
        dominant_room,
        fusion_state,
        evidence_tier,
        decision_rule,
        corridor_bleed_suppressed,
        shared_router_apex
    FROM gold.fused_home_timeline
),
slices AS (
    SELECT 'all_observed_seconds' AS eval_slice, * FROM base
    UNION ALL
    SELECT 'three_board_overlap', * FROM base WHERE lr_online AND bed_online AND bath_online
    UNION ALL
    SELECT 'two_board_s01_csi02', * FROM base WHERE lr_online AND bath_online AND NOT bed_online
    UNION ALL
    SELECT 'dark_or_dim_lighting', * FROM base WHERE lighting_regime IN ('PITCH_DARK', 'DIM')
    UNION ALL
    SELECT 'vision_online_sessions', * FROM base WHERE cam_online
),
per_strategy AS (
    -- 1. PIR only
    SELECT
        eval_slice,
        1 AS strategy_order,
        'pir_only' AS strategy,
        COUNT(*) AS evaluated_seconds,
        COUNT(*) FILTER (WHERE lr_online) AS sensor_online_seconds,
        COUNT(*) FILTER (WHERE lr_pir) AS active_seconds,
        0 AS multi_room_conflict_seconds,
        0 AS stationary_recovered_seconds,
        COUNT(*) FILTER (WHERE lr_pir AND lighting_regime IN ('PITCH_DARK', 'DIM')) AS dark_dim_active_seconds,
        0 AS corridor_bleed_suppressed_seconds,
        0 AS ambiguous_drift_quarantined_seconds,
        0 AS corroborated_multimodal_seconds
    FROM slices
    GROUP BY eval_slice

    UNION ALL

    -- 2. Ultrasonic only
    SELECT
        eval_slice,
        2,
        'ultrasonic_only',
        COUNT(*),
        COUNT(*) FILTER (WHERE lr_online),
        COUNT(*) FILTER (WHERE lr_ultrasonic_near),
        0,
        COUNT(*) FILTER (WHERE lr_ultrasonic_near AND NOT lr_pir),
        COUNT(*) FILTER (WHERE lr_ultrasonic_near AND lighting_regime IN ('PITCH_DARK', 'DIM')),
        0,
        0,
        0
    FROM slices
    GROUP BY eval_slice

    UNION ALL

    -- 3. Acoustic only
    SELECT
        eval_slice,
        3,
        'acoustic_only',
        COUNT(*),
        COUNT(*) FILTER (WHERE lr_online),
        COUNT(*) FILTER (WHERE lr_acoustic_real),
        0,
        COUNT(*) FILTER (WHERE lr_acoustic_real AND NOT lr_pir),
        COUNT(*) FILTER (WHERE lr_acoustic_real AND lighting_regime IN ('PITCH_DARK', 'DIM')),
        0,
        0,
        0
    FROM slices
    GROUP BY eval_slice

    UNION ALL

    -- 4. Vision (cam01 YOLO) only
    SELECT
        eval_slice,
        4,
        'vision_only',
        COUNT(*),
        COUNT(*) FILTER (WHERE cam_online),
        COUNT(*) FILTER (WHERE cam_person_confirmed),
        0,
        COUNT(*) FILTER (WHERE cam_person_confirmed AND NOT lr_pir),
        COUNT(*) FILTER (WHERE cam_person_confirmed AND lighting_regime IN ('PITCH_DARK', 'DIM')),
        0,
        0,
        0
    FROM slices
    GROUP BY eval_slice

    UNION ALL

    -- 5. Wi-Fi CSI only (unfused across bedroom + bathroom)
    SELECT
        eval_slice,
        5,
        'csi_only_unfused',
        COUNT(*),
        COUNT(*) FILTER (WHERE bed_online OR bath_online),
        COUNT(*) FILTER (WHERE bed_csi_active OR bath_csi_active),
        COUNT(*) FILTER (WHERE bed_csi_active AND bath_csi_active),
        COUNT(*) FILTER (WHERE (bed_csi_active OR bath_csi_active) AND NOT lr_pir),
        COUNT(*) FILTER (WHERE (bed_csi_active OR bath_csi_active) AND lighting_regime IN ('PITCH_DARK', 'DIM')),
        0,
        0,
        0
    FROM slices
    GROUP BY eval_slice

    UNION ALL

    -- 6. Naive unfused OR across all rooms (zero cross-room disambiguation)
    SELECT
        eval_slice,
        6,
        'naive_unfused_all',
        COUNT(*),
        COUNT(*) FILTER (WHERE lr_online OR cam_online OR bed_online OR bath_online),
        COUNT(*) FILTER (WHERE lr_any_active OR bed_csi_active OR bath_csi_active),
        COUNT(*) FILTER (
            WHERE (CAST(lr_any_active AS INTEGER) + CAST(bed_csi_active AS INTEGER) + CAST(bath_csi_active AS INTEGER)) >= 2
        ),
        COUNT(*) FILTER (WHERE (lr_any_active OR bed_csi_active OR bath_csi_active) AND NOT lr_pir),
        COUNT(*) FILTER (WHERE (lr_any_active OR bed_csi_active OR bath_csi_active) AND lighting_regime IN ('PITCH_DARK', 'DIM')),
        0,
        0,
        0
    FROM slices
    GROUP BY eval_slice

    UNION ALL

    -- 7. Phase 6 Transparent Rule-Based Multimodal Fusion Baseline
    SELECT
        eval_slice,
        7,
        'fused_rule_baseline',
        COUNT(*),
        COUNT(*) FILTER (WHERE lr_online OR cam_online OR bed_online OR bath_online),
        COUNT(*) FILTER (
            WHERE dominant_room NOT IN ('none', 'unknown', 'ambiguous')
              AND fusion_state != 'AMBIENT_CANDIDATE'
        ),
        COUNT(*) FILTER (WHERE dominant_room = 'multi_room'),
        COUNT(*) FILTER (
            WHERE dominant_room NOT IN ('none', 'unknown', 'ambiguous')
              AND fusion_state != 'AMBIENT_CANDIDATE'
              AND NOT lr_pir
        ),
        COUNT(*) FILTER (
            WHERE dominant_room NOT IN ('none', 'unknown', 'ambiguous')
              AND fusion_state != 'AMBIENT_CANDIDATE'
              AND lighting_regime IN ('PITCH_DARK', 'DIM')
        ),
        COUNT(*) FILTER (WHERE corridor_bleed_suppressed OR shared_router_apex),
        COUNT(*) FILTER (WHERE decision_rule = 'R8c_CSI_STATIC_DRIFT_CANDIDATE'),
        COUNT(*) FILTER (WHERE evidence_tier = 'CORROBORATED_MULTIMODAL')
    FROM slices
    GROUP BY eval_slice
)
SELECT
    eval_slice,
    strategy,
    evaluated_seconds,
    sensor_online_seconds,
    active_seconds,
    ROUND(100.0 * active_seconds / NULLIF(evaluated_seconds, 0), 2) AS active_rate_pct,
    multi_room_conflict_seconds,
    ROUND(100.0 * multi_room_conflict_seconds / NULLIF(active_seconds, 0), 2) AS conflict_share_of_active_pct,
    stationary_recovered_seconds,
    dark_dim_active_seconds,
    corridor_bleed_suppressed_seconds,
    ambiguous_drift_quarantined_seconds,
    corroborated_multimodal_seconds
FROM per_strategy
WHERE evaluated_seconds > 0
ORDER BY
    CASE eval_slice
        WHEN 'all_observed_seconds' THEN 1
        WHEN 'three_board_overlap' THEN 2
        WHEN 'two_board_s01_csi02' THEN 3
        WHEN 'dark_or_dim_lighting' THEN 4
        WHEN 'vision_online_sessions' THEN 5
        ELSE 9
    END,
    strategy_order;

-- ============================================================================
-- GOLD 12: Phase 6 Step 4 — Honest Ground-Truth Evaluation Summary
-- Joins bronze.ground_truth_labels onto gold.fused_home_timeline (1 s buckets)
-- to measure true TP/FP/FN/TN, Precision, Recall, F1, False-Alarm Rate, and
-- Room Attribution Accuracy across single-modality baselines vs. fused rules.
-- Zero rows when no walk-test labels exist; NULL when a denominator is 0.
-- ============================================================================
CREATE OR REPLACE TABLE gold.fusion_eval_summary AS
WITH joined AS (
    SELECT
        f.bucket_ts,
        gt.label_id,
        gt.session_id,
        gt.scenario_code,
        gt.expected_room,
        gt.expected_occupied,
        gt.expected_motion,
        gt.lighting_condition,
        gt.link_topology,
        f.lr_online,
        f.cam_online,
        f.bed_online,
        f.bath_online,
        f.lr_pir,
        f.lr_ultrasonic_near,
        f.lr_acoustic_real,
        f.lr_csi_active,
        f.cam_person_confirmed,
        (f.bed_motion OR f.bed_stationary) AS bed_csi_active,
        (f.bath_motion OR f.bath_stationary) AS bath_csi_active,
        (f.lr_pir OR f.lr_ultrasonic_near OR f.lr_acoustic_real OR f.lr_csi_active OR f.cam_person_confirmed) AS lr_any_active,
        f.dominant_room,
        f.fusion_state,
        f.decision_rule
    FROM gold.fused_home_timeline f
    JOIN bronze.ground_truth_labels gt
      ON f.bucket_ts >= gt.start_ts
     AND f.bucket_ts <= gt.end_ts
    QUALIFY ROW_NUMBER() OVER (PARTITION BY f.bucket_ts ORDER BY gt.labeled_at DESC, gt.label_id DESC) = 1
),
eval_slices AS (
    SELECT 'all_labeled_sessions' AS eval_slice, * FROM joined
    UNION ALL
    SELECT 'topology:' || link_topology AS eval_slice, * FROM joined
),
preds AS (
    SELECT eval_slice, 1 AS strategy_order, 'pir_only' AS strategy,
        expected_occupied, expected_room,
        lr_pir AS pred_occupied,
        CASE WHEN lr_pir THEN 'livingroom' ELSE 'none' END AS pred_room,
        FALSE AS is_conflict
    FROM eval_slices
    UNION ALL
    SELECT eval_slice, 2, 'ultrasonic_only',
        expected_occupied, expected_room,
        lr_ultrasonic_near,
        CASE WHEN lr_ultrasonic_near THEN 'livingroom' ELSE 'none' END,
        FALSE
    FROM eval_slices
    UNION ALL
    SELECT eval_slice, 3, 'acoustic_only',
        expected_occupied, expected_room,
        lr_acoustic_real,
        CASE WHEN lr_acoustic_real THEN 'livingroom' ELSE 'none' END,
        FALSE
    FROM eval_slices
    UNION ALL
    SELECT eval_slice, 4, 'vision_only',
        expected_occupied, expected_room,
        cam_person_confirmed,
        CASE WHEN cam_person_confirmed THEN 'livingroom' ELSE 'none' END,
        FALSE
    FROM eval_slices
    UNION ALL
    SELECT eval_slice, 5, 'csi_only_unfused',
        expected_occupied, expected_room,
        (bed_csi_active OR bath_csi_active),
        CASE
            WHEN bed_csi_active AND bath_csi_active THEN 'multi_room'
            WHEN bed_csi_active THEN 'bedroom'
            WHEN bath_csi_active THEN 'bathroom'
            ELSE 'none'
        END,
        (bed_csi_active AND bath_csi_active)
    FROM eval_slices
    UNION ALL
    SELECT eval_slice, 6, 'naive_unfused_all',
        expected_occupied, expected_room,
        (lr_any_active OR bed_csi_active OR bath_csi_active),
        CASE
            WHEN (CAST(lr_any_active AS INTEGER) + CAST(bed_csi_active AS INTEGER) + CAST(bath_csi_active AS INTEGER)) >= 2
                THEN 'multi_room'
            WHEN lr_any_active THEN 'livingroom'
            WHEN bed_csi_active THEN 'bedroom'
            WHEN bath_csi_active THEN 'bathroom'
            ELSE 'none'
        END,
        ((CAST(lr_any_active AS INTEGER) + CAST(bed_csi_active AS INTEGER) + CAST(bath_csi_active AS INTEGER)) >= 2)
    FROM eval_slices
    UNION ALL
    SELECT eval_slice, 7, 'fused_rule_baseline',
        expected_occupied, expected_room,
        (dominant_room NOT IN ('none', 'unknown', 'ambiguous') AND fusion_state != 'AMBIENT_CANDIDATE'),
        CASE
            WHEN dominant_room NOT IN ('none', 'unknown', 'ambiguous') AND fusion_state != 'AMBIENT_CANDIDATE'
                THEN dominant_room
            ELSE 'none'
        END,
        (dominant_room = 'multi_room')
    FROM eval_slices
),
agg AS (
    SELECT
        eval_slice,
        strategy_order,
        strategy,
        COUNT(*) AS labeled_seconds,
        COUNT(*) FILTER (WHERE expected_occupied) AS occupied_gt_seconds,
        COUNT(*) FILTER (WHERE NOT expected_occupied) AS empty_gt_seconds,
        COUNT(*) FILTER (WHERE expected_occupied AND pred_occupied) AS tp,
        COUNT(*) FILTER (WHERE NOT expected_occupied AND pred_occupied) AS fp,
        COUNT(*) FILTER (WHERE expected_occupied AND NOT pred_occupied) AS fn,
        COUNT(*) FILTER (WHERE NOT expected_occupied AND NOT pred_occupied) AS tn,
        COUNT(*) FILTER (
            WHERE expected_occupied AND (
                (expected_room = 'bedroom_or_bathroom' AND pred_room IN ('bedroom', 'bathroom'))
                OR (expected_room != 'bedroom_or_bathroom' AND pred_room = expected_room)
            )
        ) AS room_correct_seconds,
        COUNT(*) FILTER (WHERE is_conflict) AS multi_room_conflict_seconds
    FROM preds
    GROUP BY eval_slice, strategy_order, strategy
)
SELECT
    eval_slice,
    strategy,
    labeled_seconds,
    occupied_gt_seconds,
    empty_gt_seconds,
    tp,
    fp,
    fn,
    tn,
    ROUND(100.0 * tp / NULLIF(tp + fp, 0), 1) AS precision_pct,
    ROUND(100.0 * tp / NULLIF(tp + fn, 0), 1) AS recall_pct,
    ROUND(100.0 * (2.0 * tp) / NULLIF(2 * tp + fp + fn, 0), 1) AS f1_pct,
    ROUND(100.0 * fp / NULLIF(fp + tn, 0), 1) AS false_alarm_rate_pct,
    room_correct_seconds,
    ROUND(100.0 * room_correct_seconds / NULLIF(occupied_gt_seconds, 0), 1) AS room_accuracy_pct,
    multi_room_conflict_seconds
FROM agg
WHERE labeled_seconds > 0
ORDER BY
    CASE WHEN eval_slice = 'all_labeled_sessions' THEN 0 ELSE 1 END,
    eval_slice,
    strategy_order;

-- ============================================================================
-- GOLD 13: Phase 6 Step 4 — Per-Scenario Modality Complementarity Breakdown
-- Reveals exactly which scenario each modality wins or misses (e.g. stationary,
-- dark room, empty quiet, Bedroom/Bathroom corridor).
-- ============================================================================
CREATE OR REPLACE TABLE gold.fusion_eval_by_scenario AS
WITH joined AS (
    SELECT
        f.bucket_ts,
        gt.scenario_code,
        gt.expected_room,
        gt.expected_occupied,
        gt.expected_motion,
        gt.lighting_condition,
        f.lr_pir,
        f.lr_ultrasonic_near,
        f.lr_acoustic_real,
        f.lr_csi_active,
        f.cam_person_confirmed,
        (f.bed_motion OR f.bed_stationary) AS bed_csi_active,
        (f.bath_motion OR f.bath_stationary) AS bath_csi_active,
        (f.lr_pir OR f.lr_ultrasonic_near OR f.lr_acoustic_real OR f.lr_csi_active OR f.cam_person_confirmed) AS lr_any_active,
        f.dominant_room,
        f.fusion_state
    FROM gold.fused_home_timeline f
    JOIN bronze.ground_truth_labels gt
      ON f.bucket_ts >= gt.start_ts
     AND f.bucket_ts <= gt.end_ts
    QUALIFY ROW_NUMBER() OVER (PARTITION BY f.bucket_ts ORDER BY gt.labeled_at DESC, gt.label_id DESC) = 1
),
preds AS (
    SELECT scenario_code, expected_room, expected_occupied, 1 AS strategy_order, 'pir_only' AS strategy,
        lr_pir AS pred_occupied,
        CASE WHEN lr_pir THEN 'livingroom' ELSE 'none' END AS pred_room
    FROM joined
    UNION ALL
    SELECT scenario_code, expected_room, expected_occupied, 2, 'ultrasonic_only',
        lr_ultrasonic_near,
        CASE WHEN lr_ultrasonic_near THEN 'livingroom' ELSE 'none' END
    FROM joined
    UNION ALL
    SELECT scenario_code, expected_room, expected_occupied, 3, 'acoustic_only',
        lr_acoustic_real,
        CASE WHEN lr_acoustic_real THEN 'livingroom' ELSE 'none' END
    FROM joined
    UNION ALL
    SELECT scenario_code, expected_room, expected_occupied, 4, 'vision_only',
        cam_person_confirmed,
        CASE WHEN cam_person_confirmed THEN 'livingroom' ELSE 'none' END
    FROM joined
    UNION ALL
    SELECT scenario_code, expected_room, expected_occupied, 5, 'csi_only_unfused',
        (bed_csi_active OR bath_csi_active),
        CASE
            WHEN bed_csi_active AND bath_csi_active THEN 'multi_room'
            WHEN bed_csi_active THEN 'bedroom'
            WHEN bath_csi_active THEN 'bathroom'
            ELSE 'none'
        END
    FROM joined
    UNION ALL
    SELECT scenario_code, expected_room, expected_occupied, 6, 'naive_unfused_all',
        (lr_any_active OR bed_csi_active OR bath_csi_active),
        CASE
            WHEN (CAST(lr_any_active AS INTEGER) + CAST(bed_csi_active AS INTEGER) + CAST(bath_csi_active AS INTEGER)) >= 2
                THEN 'multi_room'
            WHEN lr_any_active THEN 'livingroom'
            WHEN bed_csi_active THEN 'bedroom'
            WHEN bath_csi_active THEN 'bathroom'
            ELSE 'none'
        END
    FROM joined
    UNION ALL
    SELECT scenario_code, expected_room, expected_occupied, 7, 'fused_rule_baseline',
        (dominant_room NOT IN ('none', 'unknown', 'ambiguous') AND fusion_state != 'AMBIENT_CANDIDATE'),
        CASE
            WHEN dominant_room NOT IN ('none', 'unknown', 'ambiguous') AND fusion_state != 'AMBIENT_CANDIDATE'
                THEN dominant_room
            ELSE 'none'
        END
    FROM joined
)
SELECT
    scenario_code,
    expected_room,
    expected_occupied,
    strategy,
    COUNT(*) AS labeled_seconds,
    COUNT(*) FILTER (WHERE pred_occupied) AS detected_occupied_seconds,
    ROUND(100.0 * COUNT(*) FILTER (WHERE pred_occupied) / NULLIF(COUNT(*), 0), 1) AS active_rate_pct,
    ROUND(
        100.0 * COUNT(*) FILTER (
            WHERE (NOT expected_occupied AND NOT pred_occupied)
               OR (expected_occupied AND (
                    (expected_room = 'bedroom_or_bathroom' AND pred_room IN ('bedroom', 'bathroom'))
                    OR (expected_room != 'bedroom_or_bathroom' AND pred_room = expected_room)
               ))
        ) / NULLIF(COUNT(*), 0),
        1
    ) AS scenario_correct_pct
FROM preds
GROUP BY scenario_code, expected_room, expected_occupied, strategy_order, strategy
ORDER BY scenario_code, strategy_order;
