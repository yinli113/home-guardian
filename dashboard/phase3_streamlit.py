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

import math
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


def _fresnel_ellipse_xy(
    x0: float, y0: float, x1: float, y1: float, minor_radius: float, steps: int = 48
) -> tuple[list[float], list[float]]:
    """Compute rotated 2D ellipse coordinates representing the 1st Fresnel zone between TX and RX."""
    mx, my = (x0 + x1) / 2.0, (y0 + y1) / 2.0
    dx, dy = x1 - x0, y1 - y0
    half_major = max(0.05, math.hypot(dx, dy) / 2.0)
    angle = math.atan2(dy, dx)
    ca, sa = math.cos(angle), math.sin(angle)
    xs: list[float] = []
    ys: list[float] = []
    for i in range(steps + 1):
        theta = 2.0 * math.pi * i / steps
        lx = half_major * math.cos(theta)
        ly = minor_radius * math.sin(theta)
        xs.append(mx + lx * ca - ly * sa)
        ys.append(my + lx * sa + ly * ca)
    return xs, ys


def _build_fresnel_room_map(
    latest_csi_df: pd.DataFrame,
    latest_status_df: pd.DataFrame,
    latest_living_state: str,
) -> go.Figure:
    """Render an interactive 2D Multi-Room Fresnel Link Map (honest 1x1 Wi-Fi CSI geometry)."""
    fig = go.Figure()

    # Room polygons (normalized schematic floorplan: 0..10 x 0..7)
    rooms = {
        "livingroom": dict(x0=2.2, y0=4.0, x1=7.8, y1=6.7, label="LIVING ROOM (Router + sensor01 + cam01)"),
        "bedroom": dict(x0=0.3, y0=0.4, x1=4.8, y1=3.7, label="BEDROOM (csi01 · YD-ESP32-S3)"),
        "bathroom": dict(x0=5.2, y0=0.4, x1=9.7, y1=3.7, label="BATHROOM (csi02 · Feather V2)"),
    }

    # Build lookup of latest CSI reading per location/device
    csi_by_loc: dict[str, dict] = {}
    if not latest_csi_df.empty:
        for row in latest_csi_df.to_dict("records"):
            loc = str(row.get("location", "")).lower()
            if loc not in csi_by_loc:
                csi_by_loc[loc] = row

    status_by_dev: dict[str, str] = {}
    if not latest_status_df.empty:
        for row in latest_status_df.to_dict("records"):
            dev = str(row.get("device_id", ""))
            if dev not in status_by_dev:
                status_by_dev[dev] = str(row.get("status", "unknown")).upper()

    geom_styles = {
        "DIRECT_LOS_CROSSING": ("#ef4444", "rgba(239, 68, 68, 0.28)", 0.58, "DIRECT LOS CROSSING"),
        "OFF_AXIS_MULTIPATH": ("#f59e0b", "rgba(245, 158, 11, 0.24)", 0.80, "OFF-AXIS MULTIPATH"),
        "STATIONARY_PRESENCE": ("#06b6d4", "rgba(6, 182, 212, 0.22)", 0.65, "STATIONARY PRESENCE"),
        "QUIET": ("#10b981", "rgba(16, 185, 129, 0.12)", 0.42, "QUIET"),
        "WARMUP": ("#a855f7", "rgba(168, 85, 247, 0.15)", 0.45, "WARMUP"),
        "NO_CSI_FRAMES": ("#94a3b8", "rgba(148, 163, 184, 0.10)", 0.35, "NO RF FRAMES"),
    }

    # Draw room boxes
    for loc, box in rooms.items():
        if loc == "livingroom":
            is_active = latest_living_state not in ("QUIET", "UNKNOWN")
            border = "#f97316" if is_active else "#475569"
            fill = "rgba(249, 115, 22, 0.12)" if is_active else "rgba(148, 163, 184, 0.06)"
        else:
            rec = csi_by_loc.get(loc)
            tag = str(rec.get("csi_geometry_tag", "NO_CSI_FRAMES")) if rec else "NO_CSI_FRAMES"
            border, _efill, _, _ = geom_styles.get(tag, geom_styles["NO_CSI_FRAMES"])
            fill = "rgba(148, 163, 184, 0.06)" if tag in ("QUIET", "NO_CSI_FRAMES") else _efill

        fig.add_shape(
            type="rect",
            x0=box["x0"],
            y0=box["y0"],
            x1=box["x1"],
            y1=box["y1"],
            line=dict(color=border, width=2.2),
            fillcolor=fill,
            layer="below",
        )
        fig.add_annotation(
            x=(box["x0"] + box["x1"]) / 2.0,
            y=box["y1"] - 0.25,
            text=f"<b>{box['label']}</b>",
            showarrow=False,
            font=dict(size=12, color="#e2e8f0"),
        )

    # Router TX anchor coordinates
    rx_tx = (5.0, 5.45)

    # Draw Fresnel links for Bedroom (csi01) & Bathroom (csi02)
    link_specs = [
        ("bedroom", "csi01", (1.6, 1.55)),
        ("bathroom", "csi02", (8.4, 1.55)),
    ]
    for loc, dev, (nx, ny) in link_specs:
        rec = csi_by_loc.get(loc)
        tag = str(rec.get("csi_geometry_tag", "NO_CSI_FRAMES")) if rec else "NO_CSI_FRAMES"
        line_color, fill_color, minor_r, pretty_tag = geom_styles.get(tag, geom_styles["NO_CSI_FRAMES"])

        ex, ey = _fresnel_ellipse_xy(rx_tx[0], rx_tx[1], nx, ny, minor_radius=minor_r)
        fig.add_trace(
            go.Scatter(
                x=ex,
                y=ey,
                mode="lines",
                fill="toself",
                fillcolor=fill_color,
                line=dict(color=line_color, width=2.0, dash="dot" if tag == "NO_CSI_FRAMES" else "solid"),
                name=f"Link: Router → {dev} ({loc})",
                hoverinfo="skip",
                showlegend=False,
            )
        )
        # Direct LOS centerline
        fig.add_trace(
            go.Scatter(
                x=[rx_tx[0], nx],
                y=[rx_tx[1], ny],
                mode="lines",
                line=dict(color=line_color, width=2.5 if tag == "DIRECT_LOS_CROSSING" else 1.2, dash="dash"),
                hoverinfo="skip",
                showlegend=False,
            )
        )

        # Activity blob along link / room when active
        if rec and tag in ("DIRECT_LOS_CROSSING", "OFF_AXIS_MULTIPATH", "STATIONARY_PRESENCE"):
            iz = rec.get("instant_z") or 0.0
            sz = rec.get("static_z") or 0.0
            intensity = max(float(iz), float(sz), 2.0)
            blob_size = min(62, max(24, int(18 + intensity * 3.5)))
            bx = (rx_tx[0] + nx) / 2.0 if tag == "DIRECT_LOS_CROSSING" else (nx + 0.8 if loc == "bedroom" else nx - 0.8)
            by = (rx_tx[1] + ny) / 2.0 if tag == "DIRECT_LOS_CROSSING" else ny + 0.65
            fig.add_trace(
                go.Scatter(
                    x=[bx],
                    y=[by],
                    mode="markers+text",
                    marker=dict(size=blob_size, color=line_color, opacity=0.55, line=dict(color="#ffffff", width=1.5)),
                    text=[f"{pretty_tag}<br>z={intensity:.1f}"],
                    textposition="middle center",
                    textfont=dict(size=10, color="#ffffff"),
                    hovertext=(
                        f"{dev} ({loc}) | {pretty_tag}<br>"
                        f"instant_z={rec.get('instant_z')} | static_z={rec.get('static_z')}<br>"
                        f"RSSI={rec.get('rssi_dbm')} dBm (dev={rec.get('rssi_dev_db')} dB)"
                    ),
                    hoverinfo="text",
                    showlegend=False,
                )
            )

        # Node marker + live stats card
        lwt = status_by_dev.get(dev, "NO LWT")
        if rec:
            hover = (
                f"<b>{dev} ({loc})</b><br>"
                f"Status: {lwt} | State: {pretty_tag}<br>"
                f"instant_z: {rec.get('instant_z')} | static_z: {rec.get('static_z')}<br>"
                f"RSSI: {rec.get('rssi_dbm')} dBm (dev {rec.get('rssi_dev_db')} dB)<br>"
                f"Frames/250ms: {rec.get('csi_frames')} | sub_std: {rec.get('subcarrier_std')}<br>"
                f"Last TS: {rec.get('event_ts')}"
            )
            label_txt = (
                f"<b>{dev}</b> [{lwt}]<br>"
                f"{pretty_tag}<br>"
                f"RSSI {rec.get('rssi_dbm')} dBm · z={rec.get('instant_z')}"
            )
        else:
            hover = f"<b>{dev} ({loc})</b><br>Status: {lwt}<br>Waiting for live CSI packets..."
            label_txt = f"<b>{dev}</b> [{lwt}]<br>Waiting for CSI..."

        fig.add_trace(
            go.Scatter(
                x=[nx],
                y=[ny],
                mode="markers+text",
                marker=dict(size=18, color=line_color, symbol="diamond", line=dict(color="#ffffff", width=1.5)),
                text=[label_txt],
                textposition="bottom center",
                textfont=dict(size=11, color="#f8fafc"),
                hovertext=hover,
                hoverinfo="text",
                showlegend=False,
            )
        )

    # Router TX Anchor + Living Room Nodes (sensor01, cam01)
    fig.add_trace(
        go.Scatter(
            x=[rx_tx[0]],
            y=[rx_tx[1]],
            mode="markers+text",
            marker=dict(size=20, color="#3b82f6", symbol="star", line=dict(color="#ffffff", width=1.5)),
            text=["<b>2.4 GHz Wi-Fi Router</b><br>(TX Anchor)"],
            textposition="top center",
            textfont=dict(size=11, color="#93c5fd"),
            hovertext="Home 2.4 GHz Router (Shared TX Anchor for Link 1 & Link 2)",
            hoverinfo="text",
            showlegend=False,
        )
    )
    s01_lwt = status_by_dev.get("sensor01", "n/a")
    c01_lwt = status_by_dev.get("cam01", "n/a")
    fig.add_trace(
        go.Scatter(
            x=[3.3, 6.7],
            y=[4.7, 4.7],
            mode="markers+text",
            marker=dict(size=15, color=["#f97316", "#8b5cf6"], symbol=["circle", "square"], line=dict(color="#ffffff", width=1.2)),
            text=[f"<b>sensor01</b> [{s01_lwt}]<br>{latest_living_state}", f"<b>cam01</b> [{c01_lwt}]<br>YOLO On-Demand"],
            textposition="bottom center",
            textfont=dict(size=10, color="#e2e8f0"),
            hoverinfo="text",
            showlegend=False,
        )
    )

    fig.update_layout(
        height=460,
        margin=dict(l=10, r=10, t=20, b=10),
        xaxis=dict(range=[0, 10], visible=False, fixedrange=True),
        yaxis=dict(range=[0, 7.1], visible=False, scaleanchor="x", scaleratio=1, fixedrange=True),
        plot_bgcolor="#0f172a",
        paper_bgcolor="#0f172a",
    )
    return fig


def main() -> None:
    st.title("TillYes Home Guardian — Local Multimodal, Vision & Wi-Fi CSI Analytics")
    st.caption(
        "100% Local-First DuckDB Medallion (`bronze` → `silver` → `gold`) · "
        "Multisensor (`sensor01`) + Event-Triggered Local YOLO (`cam01`) + Multi-Room Wi-Fi CSI (`csi01`, `csi02`)"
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

    tab1, tab2, tab3, tab4, tab5, tab6 = st.tabs(
        [
            "1. Occupancy & Telemetry",
            "2. Zone Transitions (Where?)",
            "3. False-Alarm & Filter Audit",
            "4. Device & LWT Health",
            "5. Vision Verification (YOLO)",
            "6. Wi-Fi CSI Room Map",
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
    # TAB 4: Device & LWT Health (All Nodes Across All Rooms)
    # -------------------------------------------------------------------------
    with tab4:
        st.subheader("Hourly Device & Network Reliability (`gold.device_health_hourly` — All Rooms)")
        health_df = query_df(
            db_path,
            """
            SELECT *
            FROM gold.device_health_hourly
            ORDER BY hour_start DESC, location, device_id
            """,
        )
        st.dataframe(health_df, use_container_width=True, hide_index=True)

        st.subheader("LWT Online / Offline Lifecycle (`silver.device_status` — All Rooms)")
        all_status_df = query_df(
            db_path,
            """
            SELECT event_ts, location, device_id, status, fw_version, ip_address, rssi_dbm, ts_source, is_lwt_offline
            FROM silver.device_status
            ORDER BY event_ts DESC
            LIMIT 200
            """,
        )
        if not all_status_df.empty:
            st.dataframe(all_status_df, use_container_width=True, hide_index=True)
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

    # -------------------------------------------------------------------------
    # TAB 6: Phase 5 Multi-Node Wireless Wi-Fi CSI Room Map & Analytics
    # -------------------------------------------------------------------------
    with tab6:
        st.subheader("Multi-Room Wireless Wi-Fi CSI Fresnel Map (`silver.csi_readings` & `gold.room_presence_1m`)")
        st.caption(
            "Honest 1×1 single-antenna ESP32 physics: tracks Fresnel-zone crossings (`DIRECT_LOS_CROSSING`), "
            "off-axis room motion (`OFF_AXIS_MULTIPATH`), and stationary presence (`STATIONARY_PRESENCE`) "
            "per router-to-node RF link using unclipped MAD robust z-scores + hysteresis."
        )

        latest_csi_df = query_df(
            db_path,
            """
            WITH ranked AS (
                SELECT
                    *,
                    ROW_NUMBER() OVER (PARTITION BY location, device_id ORDER BY event_ts DESC, sequence_id DESC) AS rn
                FROM silver.csi_readings
            )
            SELECT
                location, device_id, event_ts, csi_frames, instant_delta, instant_z,
                static_delta, static_z, rssi_dbm, rssi_dev_db, subcarrier_std, csi_geometry_tag
            FROM ranked
            WHERE rn = 1
            ORDER BY location, device_id
            """,
        )
        latest_all_status = query_df(
            db_path,
            """
            WITH ranked AS (
                SELECT
                    location, device_id, status, event_ts,
                    ROW_NUMBER() OVER (PARTITION BY device_id ORDER BY event_ts DESC) AS rn
                FROM silver.device_status
            )
            SELECT location, device_id, status, event_ts
            FROM ranked
            WHERE rn = 1
            """,
        )
        latest_lr_row = query_df(
            db_path,
            """
            SELECT room_status
            FROM gold.room_presence_1m
            WHERE location = 'livingroom'
            ORDER BY window_start DESC
            LIMIT 1
            """,
        )
        latest_lr_state = str(latest_lr_row["room_status"].iloc[0]) if not latest_lr_row.empty else "QUIET"

        st.plotly_chart(
            _build_fresnel_room_map(latest_csi_df, latest_all_status, latest_lr_state),
            use_container_width=True,
        )

        if latest_csi_df.empty:
            st.warning(
                "No Wi-Fi CSI packets ingested into `silver.csi_readings` yet. "
                "Ensure Mosquitto, `bronze_ingestor.py --live`, and `csi_probe_worker.py` are running "
                "and `csi01`/`csi02` are powered on."
            )
        else:
            csi_nodes_df = query_df(
                db_path,
                """
                SELECT DISTINCT location, device_id
                FROM silver.csi_readings
                ORDER BY location, device_id
                """,
            )
            csi_opts = [f"{r.location} / {r.device_id}" for r in csi_nodes_df.itertuples()]
            col_sel1, col_sel2 = st.columns([1.2, 1.0])
            with col_sel1:
                sel_csi_label = st.selectbox("Inspect CSI Link", options=csi_opts, index=0)
            with col_sel2:
                csi_window = st.radio(
                    "CSI Time Range",
                    options=["Last 5 Minutes", "Last 15 Minutes", "All Data"],
                    index=0,
                    horizontal=True,
                )
            csi_loc, csi_dev = [p.strip() for p in sel_csi_label.split("/", 1)]

            csi_win_sql = ""
            if csi_window == "Last 5 Minutes":
                csi_win_sql = "AND event_ts >= (SELECT MAX(event_ts) - INTERVAL '5 MINUTES' FROM silver.csi_readings WHERE location = ? AND device_id = ?)"
            elif csi_window == "Last 15 Minutes":
                csi_win_sql = "AND event_ts >= (SELECT MAX(event_ts) - INTERVAL '15 MINUTES' FROM silver.csi_readings WHERE location = ? AND device_id = ?)"
            csi_params = [csi_loc, csi_dev] * (2 if csi_win_sql else 1)

            csi_ts_df = query_df(
                db_path,
                f"""
                SELECT
                    event_ts, csi_frames, csi_dropped, baseline_ready,
                    instant_delta, instant_delta_med3, instant_z,
                    static_delta, static_delta_med3, static_z,
                    rssi_dbm, rssi_baseline, rssi_dev_db, rssi_span,
                    band_low, band_mid, band_high, subcarrier_std,
                    csi_geometry_tag
                FROM silver.csi_readings
                WHERE location = ? AND device_id = ?
                  {csi_win_sql}
                ORDER BY event_ts, sequence_id
                """,
                csi_params,
            )

            if not csi_ts_df.empty:
                m1, m2, m3, m4, m5 = st.columns(5)
                valid_ts = csi_ts_df[csi_ts_df["csi_frames"] > 0]
                avg_fps = (valid_ts["csi_frames"].mean() * 4.0) if not valid_ts.empty else 0.0
                m1.metric("CSI Packets", f"{len(csi_ts_df):,}", delta=f"~{avg_fps:.1f} RF fps")
                m2.metric("Mean RSSI", f"{valid_ts['rssi_dbm'].mean():.1f} dBm" if not valid_ts.empty else "n/a")
                m3.metric("Peak Instant Z", f"{valid_ts['instant_z'].max():.2f}" if not valid_ts.empty else "n/a")
                m4.metric("Direct-LOS Crossings", f"{int((csi_ts_df['csi_geometry_tag'] == 'DIRECT_LOS_CROSSING').sum())}")
                m5.metric("Off-Axis / Stationary", f"{int((csi_ts_df['csi_geometry_tag'] == 'OFF_AXIS_MULTIPATH').sum())} / {int((csi_ts_df['csi_geometry_tag'] == 'STATIONARY_PRESENCE').sum())}")

                fig_csi = make_subplots(
                    rows=3,
                    cols=1,
                    shared_xaxes=True,
                    vertical_spacing=0.06,
                    subplot_titles=(
                        f"{csi_dev} ({csi_loc}) — Unclipped Robust Z-Scores (instant_z vs static_z) + Geometry Tags",
                        "Wi-Fi RSSI vs Adaptive Baseline (Shadowing Dips = Direct LOS Crossing)",
                        "3-Band AGC-Normalized Subcarrier Spectrum & Multipath Spread (subcarrier_std)",
                    ),
                    row_heights=[0.42, 0.29, 0.29],
                )
                fig_csi.add_trace(
                    go.Scatter(x=csi_ts_df["event_ts"], y=csi_ts_df["instant_z"], name="instant_z (Motion)", mode="lines", line=dict(color="#f97316", width=1.8)),
                    row=1, col=1,
                )
                fig_csi.add_trace(
                    go.Scatter(x=csi_ts_df["event_ts"], y=csi_ts_df["static_z"], name="static_z (Presence)", mode="lines", line=dict(color="#06b6d4", width=1.5)),
                    row=1, col=1,
                )
                fig_csi.add_hline(y=3.5, line_dash="dash", line_color="#ef4444", row=1, col=1)
                fig_csi.add_hline(y=2.0, line_dash="dot", line_color="#94a3b8", row=1, col=1)

                for gtag, gcol, gsym in [
                    ("DIRECT_LOS_CROSSING", "#ef4444", "diamond"),
                    ("OFF_AXIS_MULTIPATH", "#f59e0b", "circle"),
                    ("STATIONARY_PRESENCE", "#06b6d4", "square"),
                ]:
                    sub = csi_ts_df[csi_ts_df["csi_geometry_tag"] == gtag]
                    if not sub.empty:
                        y_col = "static_z" if gtag == "STATIONARY_PRESENCE" else "instant_z"
                        fig_csi.add_trace(
                            go.Scatter(x=sub["event_ts"], y=sub[y_col], name=gtag, mode="markers", marker=dict(color=gcol, size=7, symbol=gsym)),
                            row=1, col=1,
                        )

                fig_csi.add_trace(
                    go.Scatter(x=csi_ts_df["event_ts"], y=csi_ts_df["rssi_dbm"], name="RSSI (dBm)", mode="lines", line=dict(color="#8b5cf6", width=1.8)),
                    row=2, col=1,
                )
                fig_csi.add_trace(
                    go.Scatter(x=csi_ts_df["event_ts"], y=csi_ts_df["rssi_baseline"], name="RSSI Baseline", mode="lines", line=dict(color="#94a3b8", width=1.2, dash="dash")),
                    row=2, col=1,
                )

                fig_csi.add_trace(
                    go.Scatter(x=csi_ts_df["event_ts"], y=csi_ts_df["band_low"], name="band_low (-26..-10)", mode="lines", line=dict(color="#3b82f6", width=1.4)),
                    row=3, col=1,
                )
                fig_csi.add_trace(
                    go.Scatter(x=csi_ts_df["event_ts"], y=csi_ts_df["band_mid"], name="band_mid (-9..+9)", mode="lines", line=dict(color="#10b981", width=1.4)),
                    row=3, col=1,
                )
                fig_csi.add_trace(
                    go.Scatter(x=csi_ts_df["event_ts"], y=csi_ts_df["band_high"], name="band_high (+10..+26)", mode="lines", line=dict(color="#ec4899", width=1.4)),
                    row=3, col=1,
                )
                fig_csi.update_layout(height=700, margin=dict(l=20, r=20, t=40, b=20), hovermode="x unified")
                st.plotly_chart(fig_csi, use_container_width=True)

            # Whole-home room presence timeline + per-link 1m summary
            room_df = query_df(
                db_path,
                """
                SELECT *
                FROM gold.room_presence_1m
                ORDER BY window_start DESC, location
                LIMIT 150
                """,
            )
            csi_1m_df = query_df(
                db_path,
                """
                SELECT *
                FROM gold.csi_activity_1m
                ORDER BY window_start DESC, location, device_id
                LIMIT 150
                """,
            )

            col_c1, col_c2 = st.columns(2)
            with col_c1:
                st.subheader("Whole-Home Room Presence (`gold.room_presence_1m`)")
                if not room_df.empty:
                    status_code = {
                        "QUIET": 0,
                        "STATIONARY_PRESENCE": 1,
                        "ACTIVE_MOTION": 2,
                        "ACTIVE_DIRECT_LOS": 3,
                        "CONFIRMED_MULTIMODAL": 4,
                    }
                    hm_df = room_df.copy()
                    hm_df["status_num"] = hm_df["room_status"].map(status_code).fillna(0)
                    piv = hm_df.pivot_table(index="location", columns="window_start", values="status_num", aggfunc="max")
                    fig_hm = px.imshow(
                        piv,
                        aspect="auto",
                        color_continuous_scale=[[0.0, "#1e293b"], [0.25, "#06b6d4"], [0.5, "#f59e0b"], [0.75, "#ef4444"], [1.0, "#10b981"]],
                        zmin=0,
                        zmax=4,
                        title="Room Activity Heatmap (0=Quiet, 1=Stationary, 2=Motion, 3=Direct-LOS, 4=Multimodal)",
                    )
                    fig_hm.update_layout(height=280, margin=dict(l=10, r=10, t=40, b=10))
                    st.plotly_chart(fig_hm, use_container_width=True)
                st.dataframe(room_df, use_container_width=True, hide_index=True)

            with col_c2:
                st.subheader("Per-Link 1-Minute CSI Rollups (`gold.csi_activity_1m`)")
                st.dataframe(csi_1m_df, use_container_width=True, hide_index=True)


if __name__ == "__main__":
    main()
