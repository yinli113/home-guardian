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
)
SELECT
    location,
    device_id,
    session_id,
    session_start,
    session_end,
    duration_s,
    active_packet_count,
    (CAST(has_pir AS INTEGER) + CAST(has_ultrasonic AS INTEGER) + CAST(has_acoustic AS INTEGER) + CAST(has_lux AS INTEGER)) AS modality_count,
    list_filter(
        [
            CASE WHEN has_pir THEN 'pir' END,
            CASE WHEN has_ultrasonic THEN 'ultrasonic' END,
            CASE WHEN has_acoustic THEN 'acoustic' END,
            CASE WHEN has_lux THEN 'lux' END
        ],
        lambda x: x IS NOT NULL
    ) AS evidence_sources,
    CASE
        WHEN (CAST(has_pir AS INTEGER) + CAST(has_ultrasonic AS INTEGER) + CAST(has_acoustic AS INTEGER) + CAST(has_lux AS INTEGER)) >= 2
            THEN 'CONFIRMED_MULTIMODAL'
        WHEN has_pir THEN 'ACTIVE_MOTION'
        WHEN has_ultrasonic THEN 'STATIONARY_NEAR'
        WHEN has_acoustic THEN 'ACOUSTIC_EVENT_ONLY'
        ELSE 'AMBIENT_ONLY_CANDIDATE'
    END AS session_class,
    min_distance_cm,
    peak_sound_raw,
    lux_range
FROM agg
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
            CASE WHEN to_zone = 'LIGHTS_OFF_EXIT' THEN 'lux' END
        ],
        lambda x: x IS NOT NULL
    ) AS evidence_sources
FROM run_summary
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
-- GOLD 5: Hourly Device & LWT Health Rollups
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
)
SELECT
    COALESCE(t.location, l.location) AS location,
    COALESCE(t.device_id, l.device_id) AS device_id,
    COALESCE(t.hour_start, l.hour_start) AS hour_start,
    l.latest_fw_version,
    t.first_seen_ts,
    t.last_seen_ts,
    COALESCE(t.telemetry_ticks, 0) AS telemetry_ticks,
    COALESCE(t.observed_span_s, 0) AS observed_span_s,
    ROUND(
        LEAST(100.0, 100.0 * COALESCE(t.telemetry_ticks, 0) / NULLIF(t.observed_span_s, 0)),
        1
    ) AS telemetry_delivery_pct,
    COALESCE(l.online_events, 0) AS online_events,
    COALESCE(l.lwt_offline_drops, 0) AS lwt_offline_drops,
    t.ntp_synced_pct,
    t.ingest_lag_p50_ms,
    t.ingest_lag_p95_ms,
    t.rssi_mean_dbm,
    t.rssi_min_dbm,
    t.ultrasonic_ok_pct,
    t.bh1750_ok_pct,
    t.degraded_pct,
    t.sound_do_stuck_pct
FROM tele_hourly t
FULL OUTER JOIN lwt_hourly l
  ON t.location = l.location
 AND t.device_id = l.device_id
 AND t.hour_start = l.hour_start
ORDER BY location, device_id, hour_start;
