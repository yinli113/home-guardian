#!/usr/bin/env python3
"""TillYes Home Guardian — Phase 3 Local Analytics Dashboard (DuckDB Medallion + Streamlit).

Reads local Bronze/Silver/Gold tables from database/home_guardian.duckdb (100% local-first)
to answer:
  1. Occupancy & Activity (1-minute rollups + stitched multi-modal sessions)
  2. Spatial Movement & Zone Transitions ("Where did the person move / go?")
  3. False-Alarm & Step-Aware Ultrasonic Filter Audit (Raw vs. Silver-verified)
  4. Device, Network & LWT Health (uptime, LWT drops, NTP lag, RSSI, sensor faults)

Run locally:
  .venv/bin/streamlit run dashboard/phase3_streamlit.py --server.address 127.0.0.1 --server.port 8501
"""

from __future__ import annotations

import pathlib
import sys

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st

REPO_ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from data_pipeline.build_medallion import (
    DEFAULT_DB_PATH,
    connect_with_retry,
    rebuild_medallion,
)

st.set_page_config(
    page_title="TillYes Home Guardian — Local Multimodal Analytics",
    page_icon="🏠",
    layout="wide",
)


def query_df(db_path: pathlib.Path, sql: str, params: list | None = None) -> pd.DataFrame:
    """Run a short-lived read-only DuckDB query so the live Bronze ingestor is never blocked."""
    con = connect_with_retry(db_path, read_only=True)
    try:
        if params:
            return con.execute(sql, params).df()
        return con.execute(sql).df()
    finally:
        con.close()


def main() -> None:
    st.title("TillYes Home Guardian — Local Multimodal & Vision Analytics")
    st.caption(
        "100% Local-First DuckDB Medallion (`bronze` → `silver` → `gold`) · "
        "Multisensor (`sensor01`) + Event-Triggered Local YOLO (`cam01`)"
    )

    with st.sidebar:
        st.header("Pipeline Controls")
        db_str = st.text_input("DuckDB Path", value=str(DEFAULT_DB_PATH))
        db_path = pathlib.Path(db_str)

        col_a, col_b = st.columns(2)
        with col_a:
            if st.button("Rebuild Gold", use_container_width=True):
                with st.spinner("Running Silver & Gold SQL..."):
                    counts = rebuild_medallion(db_path)
                st.success(
                    f"Rebuilt: {counts['silver.sensor_readings']:,} Silver · "
                    f"{counts['gold.occupancy_sessions']} Sessions"
                )
        with col_b:
            if st.button("Refresh", use_container_width=True):
                st.rerun()

        if not db_path.exists():
            st.error(f"Database not found: `{db_path}`")
            st.info(
                "Run `bronze_ingestor.py --backfill <file.jsonl> --rebuild` "
                "or `--live` to populate Bronze first."
            )
            st.stop()

        nodes_df = query_df(
            db_path,
            """
            SELECT DISTINCT location, device_id
            FROM silver.sensor_readings
            ORDER BY location, device_id
            """,
        )
        if nodes_df.empty:
            st.warning("No Silver sensor readings yet. Wait for live MQTT packets or backfill JSONL.")
            st.stop()

        node_options = [f"{r.location} / {r.device_id}" for r in nodes_df.itertuples()]
        selected_node = st.selectbox("Sensor Node", options=node_options, index=0)
        sel_location, sel_device = [part.strip() for part in selected_node.split("/", 1)]

        bounds_df = query_df(
            db_path,
            """
            SELECT MIN(event_ts) AS min_ts, MAX(event_ts) AS max_ts, COUNT(*) AS n
            FROM silver.sensor_readings
            WHERE location = ? AND device_id = ?
            """,
            [sel_location, sel_device],
        )
        min_ts = bounds_df["min_ts"].iloc[0]
        max_ts = bounds_df["max_ts"].iloc[0]

        st.markdown("---")
        st.markdown(f"**Node:** `{sel_location}/{sel_device}`")
        st.markdown(f"**Span:** `{min_ts}` → `{max_ts}`")
        st.markdown(f"**Silver Rows:** `{int(bounds_df['n'].iloc[0]):,}`")

        window_choice = st.radio(
            "Timeline Slice",
            options=["All Data", "Last 30 Minutes", "Last 10 Minutes"],
            index=0,
        )

    time_filter_sql = ""
    if window_choice == "Last 30 Minutes":
        time_filter_sql = "AND event_ts >= (SELECT MAX(event_ts) - INTERVAL '30 MINUTES' FROM silver.sensor_readings WHERE location = ? AND device_id = ?)"
    elif window_choice == "Last 10 Minutes":
        time_filter_sql = "AND event_ts >= (SELECT MAX(event_ts) - INTERVAL '10 MINUTES' FROM silver.sensor_readings WHERE location = ? AND device_id = ?)"

    filter_params = [sel_location, sel_device] * (2 if time_filter_sql else 1)

    # Load summary data
    counts_df = query_df(
        db_path,
        """
        SELECT
            (SELECT COUNT(*) FROM bronze.mqtt_raw) AS bronze_rows,
            (SELECT COUNT(*) FROM silver.malformed_raw) AS malformed_rows,
            (SELECT COUNT(*) FROM silver.sensor_readings WHERE location = ? AND device_id = ?) AS silver_rows,
            (SELECT COUNT(*) FROM gold.occupancy_sessions WHERE location = ? AND device_id = ?) AS session_count,
            (SELECT COALESCE(SUM(false_sound_do_stuck_events), 0) FROM gold.false_alarm_breakdown WHERE location = ? AND device_id = ?) AS false_sound_events,
            (SELECT COALESCE(SUM(ultrasonic_spikes_removed), 0) FROM gold.false_alarm_breakdown WHERE location = ? AND device_id = ?) AS spikes_removed,
            (SELECT COUNT(*) FROM silver.vision_detections WHERE location = ?) AS vision_snapshots,
            (SELECT COUNT(*) FROM silver.vision_detections WHERE location = ? AND person_detected) AS vision_person_hits
        """,
        [sel_location, sel_device] * 4 + [sel_location, sel_location],
    )
    status_df = query_df(
        db_path,
        """
        SELECT event_ts, device_id, status, fw_version, ip_address, rssi_dbm, ts_source, is_lwt_offline
        FROM silver.device_status
        WHERE location = ?
        ORDER BY event_ts DESC
        """,
        [sel_location],
    )
    sel_status_df = status_df[status_df["device_id"] == sel_device] if not status_df.empty else status_df
    latest_status = sel_status_df["status"].iloc[0].upper() if not sel_status_df.empty else "UNKNOWN"
    latest_fw = (
        sel_status_df["fw_version"].dropna().iloc[0]
        if (not sel_status_df.empty and sel_status_df["fw_version"].notna().any())
        else "n/a"
    )

    vision_snaps = int(counts_df["vision_snapshots"].iloc[0])
    vision_hits = int(counts_df["vision_person_hits"].iloc[0])

    # Top KPI row
    k1, k2, k3, k4, k5, k6 = st.columns(6)
    k1.metric("Sensor Status (LWT)", latest_status, delta=f"fw {latest_fw}")
    k2.metric("Bronze Raw Packets", f"{int(counts_df['bronze_rows'].iloc[0]):,}", delta=f"{int(counts_df['malformed_rows'].iloc[0])} malformed")
    k3.metric("Occupancy Sessions", f"{int(counts_df['session_count'].iloc[0])}")
    k4.metric("YOLO Vision Checks", f"{vision_snaps}", delta=f"{vision_hits} person confirmed")
    k5.metric("False SOUND_DO Filtered", f"{int(counts_df['false_sound_events'].iloc[0]):,}")
    k6.metric("Ultrasonic Spikes Cleaned", f"{int(counts_df['spikes_removed'].iloc[0]):,}")

    tab1, tab2, tab3, tab4, tab5 = st.tabs(
        [
            "1. Occupancy & Telemetry",
            "2. Zone Transitions (Where?)",
            "3. False-Alarm & Filter Audit",
            "4. Device & LWT Health",
            "5. Vision Verification (YOLO)",
        ]
    )

    # -------------------------------------------------------------------------
    # TAB 1: Occupancy & Telemetry
    # -------------------------------------------------------------------------
    with tab1:
        tele_df = query_df(
            db_path,
            f"""
            SELECT
                event_ts,
                sort_ts,
                pir,
                pir_nearby_2s,
                distance_cm_raw,
                distance_cm_clean,
                distance_filter_tag,
                room_wall_baseline_cm,
                light_lux,
                sound_level_raw,
                sound_do,
                sound_do_stuck_flag,
                is_acoustic_real,
                rssi_dbm,
                device_state,
                is_degraded
            FROM silver.sensor_readings
            WHERE location = ? AND device_id = ?
              AND msg_type = 'telemetry'
              {time_filter_sql}
            ORDER BY sort_ts
            """,
            filter_params,
        )

        st.subheader("Cleaned 1 Hz Multimodal Sensor Timeline")
        if not tele_df.empty:
            fig = make_subplots(
                rows=4,
                cols=1,
                shared_xaxes=True,
                vertical_spacing=0.05,
                subplot_titles=(
                    "Ultrasonic Distance (Raw vs. Step-Aware Cleaned cm) + PIR Motion",
                    "Ambient Light (BH1750 Lux)",
                    "Acoustic Peak-to-Peak (Analog AO vs. Threshold = 80)",
                    "Wi-Fi RSSI (dBm)",
                ),
                row_heights=[0.36, 0.22, 0.22, 0.20],
            )

            # Row 1: Raw vs Clean distance + spike/step markers
            fig.add_trace(
                go.Scatter(
                    x=tele_df["sort_ts"],
                    y=tele_df["distance_cm_raw"],
                    name="Raw Distance (cm)",
                    mode="lines",
                    line=dict(color="rgba(148, 163, 184, 0.55)", width=1.2, dash="dot"),
                ),
                row=1,
                col=1,
            )
            fig.add_trace(
                go.Scatter(
                    x=tele_df["sort_ts"],
                    y=tele_df["distance_cm_clean"],
                    name="Cleaned Distance (cm)",
                    mode="lines",
                    line=dict(color="#0284c7", width=2.0),
                ),
                row=1,
                col=1,
            )

            spikes = tele_df[tele_df["distance_filter_tag"] == "SPIKE_FILTERED"]
            if not spikes.empty:
                fig.add_trace(
                    go.Scatter(
                        x=spikes["sort_ts"],
                        y=spikes["distance_cm_raw"],
                        name="SPIKE_FILTERED (Raw Glitch)",
                        mode="markers",
                        marker=dict(color="#ef4444", size=7, symbol="x"),
                    ),
                    row=1,
                    col=1,
                )

            fast_cross = tele_df[tele_df["distance_filter_tag"] == "FAST_CROSSING"]
            if not fast_cross.empty:
                fig.add_trace(
                    go.Scatter(
                        x=fast_cross["sort_ts"],
                        y=fast_cross["distance_cm_clean"],
                        name="FAST_CROSSING (PIR-Verified)",
                        mode="markers",
                        marker=dict(color="#f59e0b", size=8, symbol="diamond"),
                    ),
                    row=1,
                    col=1,
                )

            pir_on = tele_df[tele_df["pir"] == True]  # noqa: E712
            if not pir_on.empty:
                fig.add_trace(
                    go.Scatter(
                        x=pir_on["sort_ts"],
                        y=[0.0] * len(pir_on),
                        name="PIR Active",
                        mode="markers",
                        marker=dict(color="#f97316", size=6, symbol="line-ns-open"),
                    ),
                    row=1,
                    col=1,
                )

            # Row 2: Lux
            fig.add_trace(
                go.Scatter(
                    x=tele_df["sort_ts"],
                    y=tele_df["light_lux"],
                    name="Light (lux)",
                    mode="lines",
                    line=dict(color="#eab308", width=1.8),
                ),
                row=2,
                col=1,
            )

            # Row 3: Acoustic AO
            fig.add_trace(
                go.Scatter(
                    x=tele_df["sort_ts"],
                    y=tele_df["sound_level_raw"],
                    name="Sound AO p2p",
                    mode="lines",
                    line=dict(color="#ec4899", width=1.6),
                ),
                row=3,
                col=1,
            )
            fig.add_hline(y=80, line_dash="dash", line_color="#94a3b8", row=3, col=1)

            # Row 4: RSSI
            fig.add_trace(
                go.Scatter(
                    x=tele_df["sort_ts"],
                    y=tele_df["rssi_dbm"],
                    name="RSSI (dBm)",
                    mode="lines",
                    line=dict(color="#8b5cf6", width=1.6),
                ),
                row=4,
                col=1,
            )

            fig.update_layout(height=760, margin=dict(l=20, r=20, t=40, b=20), hovermode="x unified")
            st.plotly_chart(fig, use_container_width=True)

        c1, c2 = st.columns([1.2, 1.0])
        with c1:
            st.subheader("Stitched Occupancy Sessions (`gold.occupancy_sessions`)")
            sessions_df = query_df(
                db_path,
                """
                SELECT
                    session_id,
                    session_start,
                    session_end,
                    duration_s,
                    session_class,
                    evidence_sources,
                    vision_person_confirmed,
                    vision_max_person_count,
                    vision_max_person_conf,
                    min_distance_cm,
                    peak_sound_raw,
                    lux_range
                FROM gold.occupancy_sessions
                WHERE location = ? AND device_id = ?
                ORDER BY session_start DESC
                """,
                [sel_location, sel_device],
            )
            st.dataframe(sessions_df, use_container_width=True, hide_index=True)

        with c2:
            st.subheader("1-Minute Activity Windows (`gold.activity_1m`)")
            act_df = query_df(
                db_path,
                """
                SELECT
                    window_start,
                    minute_status,
                    pir_trigger_count,
                    pir_duty_pct,
                    distance_median_cm,
                    near_zone_pct,
                    sound_peak_max,
                    false_sound_do_events,
                    rssi_mean_dbm
                FROM gold.activity_1m
                WHERE location = ? AND device_id = ?
                ORDER BY window_start DESC
                """,
                [sel_location, sel_device],
            )
            st.dataframe(act_df, use_container_width=True, hide_index=True)

    # -------------------------------------------------------------------------
    # TAB 2: Spatial Movement & Zone Transitions
    # -------------------------------------------------------------------------
    with tab2:
        st.subheader("Spatial Zone Transitions (`gold.zone_transitions`)")
        st.info(
            "**Single-node today:** Infers coarse movement & presence states (`EMPTY_WALL`, "
            "`APPROACHING`, `NEAR_ZONE_ACTIVE`, `NEAR_ZONE_STATIONARY`, `FAST_CROSSING`, "
            "`DEPARTING`, `ROOM_MOTION_OFF_AXIS`, `LIGHTS_OFF_EXIT`) with transparent evidence. "
            "**Phase 4 (Freenove CAM YOLO)** & **Phase 5 (2nd ESP32-S3 / Feather V2 Wi-Fi CSI)** "
            "append directly into this exact schema to track room-to-room funnels."
        )

        trans_df = query_df(
            db_path,
            """
            SELECT
                transition_seq,
                transition_ts,
                from_zone,
                to_zone,
                dwell_s,
                distance_before_cm,
                distance_after_cm,
                light_lux,
                lux_delta_5s,
                evidence_sources,
                vision_person_confirmed,
                vision_person_count,
                vision_max_person_conf
            FROM gold.zone_transitions
            WHERE location = ? AND device_id = ?
            ORDER BY transition_ts DESC
            """,
            [sel_location, sel_device],
        )

        if not trans_df.empty:
            col_left, col_right = st.columns(2)
            with col_left:
                dwell_df = (
                    trans_df.groupby("to_zone", as_index=False)
                    .agg(transitions=("transition_seq", "count"), total_dwell_s=("dwell_s", "sum"))
                    .sort_values("total_dwell_s", ascending=False)
                )
                fig_dwell = px.bar(
                    dwell_df,
                    x="to_zone",
                    y="total_dwell_s",
                    text="transitions",
                    title="Total Dwell Time by Spatial Zone (label = transition count)",
                    labels={"to_zone": "Zone State", "total_dwell_s": "Total Dwell (s)"},
                    color="to_zone",
                )
                fig_dwell.update_layout(showlegend=False, height=360)
                st.plotly_chart(fig_dwell, use_container_width=True)

            with col_right:
                pairs_df = (
                    trans_df.assign(path=trans_df["from_zone"] + " → " + trans_df["to_zone"])
                    .groupby("path", as_index=False)
                    .agg(count=("transition_seq", "count"), avg_dwell_s=("dwell_s", "mean"))
                    .sort_values("count", ascending=False)
                    .head(12)
                )
                fig_pairs = px.bar(
                    pairs_df.iloc[::-1],
                    x="count",
                    y="path",
                    orientation="h",
                    title="Most Frequent Movement Transitions",
                    labels={"count": "Transitions", "path": "From → To"},
                )
                fig_pairs.update_layout(height=360)
                st.plotly_chart(fig_pairs, use_container_width=True)

            st.subheader("Chronological Zone Transition Trail")
            st.dataframe(trans_df, use_container_width=True, hide_index=True)
        else:
            st.write("No zone transitions recorded yet.")

    # -------------------------------------------------------------------------
    # TAB 3: False-Alarm & Signal Filter Audit
    # -------------------------------------------------------------------------
    with tab3:
        st.subheader("Raw Events vs. Silver-Verified Events (`gold.false_alarm_breakdown`)")
        fa_df = query_df(
            db_path,
            """
            SELECT *
            FROM gold.false_alarm_breakdown
            WHERE location = ? AND device_id = ?
            ORDER BY hour_start
            """,
            [sel_location, sel_device],
        )
        if not fa_df.empty:
            totals = {
                "False SOUND_DO Spam": int(fa_df["false_sound_do_stuck_events"].sum()),
                "Verified Real Sound (AO >= 80)": int(fa_df["verified_real_sound_events"].sum()),
                "PIR Motion Starts": int(fa_df["pir_start_events"].sum()),
                "Light Change Events": int(fa_df["light_change_events"].sum()),
            }
            fig_fa = px.bar(
                x=list(totals.keys()),
                y=list(totals.values()),
                color=list(totals.keys()),
                title="Event Breakdown: Real Multimodal Triggers vs. Stuck-Pot False Alarms",
                labels={"x": "Category", "y": "Event Packets"},
                text=list(totals.values()),
            )
            fig_fa.update_layout(showlegend=False, height=340)
            st.plotly_chart(fig_fa, use_container_width=True)
            st.dataframe(fa_df, use_container_width=True, hide_index=True)

        st.subheader("Step-Aware + Cross-Modal Ultrasonic Filter Audit")
        tag_df = query_df(
            db_path,
            """
            SELECT
                distance_filter_tag,
                COUNT(*) AS total_rows,
                COUNT(*) FILTER (WHERE msg_type = 'telemetry') AS telemetry_1hz_rows,
                ROUND(AVG(ABS(distance_cm_raw - distance_cm_clean)), 1) AS mean_correction_cm
            FROM silver.sensor_readings
            WHERE location = ? AND device_id = ?
            GROUP BY distance_filter_tag
            ORDER BY total_rows DESC
            """,
            [sel_location, sel_device],
        )
        st.dataframe(tag_df, use_container_width=True, hide_index=True)

        st.markdown("**Recent Non-Trivial Ultrasonic Events (`SPIKE_FILTERED`, `FAST_CROSSING`, `STEP_ENTER`, `STEP_DEPART`)**")
        jump_examples = query_df(
            db_path,
            """
            SELECT
                event_ts,
                msg_type,
                distance_filter_tag,
                distance_cm_raw,
                distance_cm_clean,
                pir_nearby_2s,
                sound_level_raw,
                device_state
            FROM silver.sensor_readings
            WHERE location = ? AND device_id = ?
              AND distance_filter_tag IN ('SPIKE_FILTERED', 'FAST_CROSSING', 'STEP_ENTER', 'STEP_DEPART')
            ORDER BY sort_ts DESC
            LIMIT 100
            """,
            [sel_location, sel_device],
        )
        st.dataframe(jump_examples, use_container_width=True, hide_index=True)

    # -------------------------------------------------------------------------
    # TAB 4: Device & LWT Health (All Nodes in Location: sensor01 + cam01)
    # -------------------------------------------------------------------------
    with tab4:
        st.subheader("Hourly Device & Network Reliability (`gold.device_health_hourly`)")
        health_df = query_df(
            db_path,
            """
            SELECT *
            FROM gold.device_health_hourly
            WHERE location = ?
            ORDER BY hour_start DESC, device_id
            """,
            [sel_location],
        )
        st.dataframe(health_df, use_container_width=True, hide_index=True)

        st.subheader("LWT Online / Offline Lifecycle (`silver.device_status` — All Nodes)")
        if not status_df.empty:
            st.dataframe(status_df, use_container_width=True, hide_index=True)
        else:
            st.write("No `/status` lifecycle messages captured yet.")

    # -------------------------------------------------------------------------
    # TAB 5: Phase 4 Event-Triggered Local YOLO Vision Verification
    # -------------------------------------------------------------------------
    with tab5:
        st.subheader("Event-Triggered Vision Verification (`silver.vision_detections` & `gold.vision_trigger_accuracy`)")
        st.info(
            "**100% Privacy-Preserving & Event-Triggered:** `cam01` captures single VGA snapshots on demand "
            "only when local sensors trigger; raw pixels are discarded in RAM immediately after local Apple Silicon "
            "YOLO inference, storing only structured counts, confidence, latency, and normalized centroids."
        )

        vision_df = query_df(
            db_path,
            """
            SELECT
                event_ts,
                device_id,
                trigger_source_device,
                trigger_event,
                camera_sensor,
                person_detected,
                person_count,
                object_count,
                max_person_conf,
                detected_classes,
                primary_person_cx,
                primary_person_cy,
                camera_capture_ms,
                http_fetch_ms,
                inference_ms,
                total_latency_ms,
                jpeg_bytes,
                model,
                device_backend
            FROM silver.vision_detections
            WHERE location = ?
            ORDER BY event_ts DESC
            LIMIT 200
            """,
            [sel_location],
        )
        acc_df = query_df(
            db_path,
            """
            SELECT *
            FROM gold.vision_trigger_accuracy
            WHERE location = ?
            ORDER BY total_snapshots DESC
            """,
            [sel_location],
        )

        if vision_df.empty:
            st.warning(
                "No vision detections ingested yet. Start `vision/yolo_worker.py` alongside "
                "`data_pipeline/bronze_ingestor.py --live` and trigger `sensor01` (or publish to "
                "`home/livingroom/cam01/trigger`)."
            )
        else:
            v1, v2, v3, v4 = st.columns(4)
            total_v = len(vision_df)
            confirmed_v = int(vision_df["person_detected"].sum())
            rate_v = 100.0 * confirmed_v / total_v if total_v else 0.0
            v1.metric("Vision Snapshots", f"{total_v}")
            v2.metric("Person Confirmation Rate", f"{rate_v:.1f}%", delta=f"{confirmed_v}/{total_v} frames")
            v3.metric("Median YOLO Inference", f"{vision_df['inference_ms'].median():.1f} ms", delta=str(vision_df["device_backend"].iloc[0]))
            v4.metric("Median End-to-End Latency", f"{vision_df['total_latency_ms'].median():.1f} ms", delta=f"cam {vision_df['camera_capture_ms'].median():.0f} ms")

            col_vl, col_vr = st.columns(2)
            with col_vl:
                if not acc_df.empty:
                    fig_acc = px.bar(
                        acc_df,
                        x="trigger_event",
                        y="person_confirmation_rate_pct",
                        text="total_snapshots",
                        color="trigger_event",
                        title="Person Confirmation Rate (%) by Trigger Event (label = snapshot count)",
                        labels={
                            "trigger_event": "Trigger Event",
                            "person_confirmation_rate_pct": "Person Confirmed (%)",
                        },
                        range_y=[0, 110],
                    )
                    fig_acc.update_layout(showlegend=False, height=340)
                    st.plotly_chart(fig_acc, use_container_width=True)

            with col_vr:
                centroids = vision_df.dropna(subset=["primary_person_cx", "primary_person_cy"])
                if not centroids.empty:
                    fig_pos = px.scatter(
                        centroids,
                        x="primary_person_cx",
                        y="primary_person_cy",
                        color="max_person_conf",
                        size="person_count",
                        hover_data=["event_ts", "trigger_event", "max_person_conf"],
                        title="Privacy-Safe Person Centroid Map (Normalized Camera Frame 0–1)",
                        labels={"primary_person_cx": "Horizontal X (0=Left, 1=Right)", "primary_person_cy": "Vertical Y (0=Top, 1=Bottom)"},
                        range_x=[0, 1],
                        range_y=[1, 0],
                        color_continuous_scale="Viridis",
                    )
                    fig_pos.update_layout(height=340)
                    st.plotly_chart(fig_pos, use_container_width=True)
                else:
                    st.info("No person centroids detected in the current window yet.")

            st.subheader("Trigger Accuracy & Latency Rollup (`gold.vision_trigger_accuracy`)")
            st.dataframe(acc_df, use_container_width=True, hide_index=True)

            st.subheader("Recent Vision Detections (`silver.vision_detections`)")
            st.dataframe(vision_df, use_container_width=True, hide_index=True)


if __name__ == "__main__":
    main()
