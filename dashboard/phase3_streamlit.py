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


def table_exists(db_path: pathlib.Path, schema_name: str, table_name: str) -> bool:
    """Return True if schema_name.table_name exists in DuckDB (graceful pre-rebuild guard)."""
    df = query_df(
        db_path,
        """
        SELECT COUNT(*) AS n
        FROM information_schema.tables
        WHERE table_schema = ? AND table_name = ?
        """,
        [schema_name, table_name],
    )
    return bool(not df.empty and int(df["n"].iloc[0]) > 0)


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
    """Render an interactive full-width 2D Multi-Room Fresnel Link Map (honest 1x1 Wi-Fi CSI geometry)."""
    fig = go.Figure()

    # Wide schematic floorplan coordinates (0..14 x 0..7.6) matching wide Streamlit canvas
    rooms = {
        "livingroom": dict(x0=2.4, y0=4.35, x1=11.6, y1=7.25, label="LIVING ROOM (Router + sensor01 + cam01)"),
        "bedroom": dict(x0=0.4, y0=0.35, x1=6.7, y1=3.90, label="BEDROOM (csi01 · YD-ESP32-S3)"),
        "bathroom": dict(x0=7.3, y0=0.35, x1=13.6, y1=3.90, label="BATHROOM (csi02 · Feather V2)"),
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
        "DIRECT_LOS_CROSSING": ("#ef4444", "rgba(239, 68, 68, 0.25)", 0.68, "DIRECT LOS CROSSING"),
        "OFF_AXIS_MULTIPATH": ("#f59e0b", "rgba(245, 158, 11, 0.22)", 0.92, "OFF-AXIS MULTIPATH"),
        "STATIONARY_PRESENCE": ("#06b6d4", "rgba(6, 182, 212, 0.20)", 0.78, "STATIONARY PRESENCE"),
        "QUIET": ("#10b981", "rgba(16, 185, 129, 0.12)", 0.48, "QUIET"),
        "WARMUP": ("#a855f7", "rgba(168, 85, 247, 0.15)", 0.50, "WARMUP"),
        "NO_CSI_FRAMES": ("#94a3b8", "rgba(148, 163, 184, 0.10)", 0.40, "NO RF FRAMES"),
    }

    bed_rec = csi_by_loc.get("bedroom")
    is_peer_local = bool(bed_rec and str(bed_rec.get("link_topology", "")).strip().lower() == "peer_local")

    # Draw room boxes
    for loc, box in rooms.items():
        if loc == "livingroom":
            is_active = latest_living_state not in ("QUIET", "UNKNOWN")
            border = "#f97316" if is_active else "#475569"
            fill = "rgba(249, 115, 22, 0.10)" if is_active else "rgba(148, 163, 184, 0.06)"
        elif is_peer_local and loc in ("bedroom", "bathroom"):
            # Under peer_local, csi02 (Bathroom TX) -> csi01 (Bedroom RX) spans both rooms across the hallway
            tag = str(bed_rec.get("csi_geometry_tag", "NO_CSI_FRAMES")) if bed_rec else "NO_CSI_FRAMES"
            border, _efill, _, _ = geom_styles.get(tag, geom_styles["NO_CSI_FRAMES"])
            fill = "rgba(148, 163, 184, 0.06)" if tag in ("QUIET", "NO_CSI_FRAMES") else _efill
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
            line=dict(color=border, width=2.4),
            fillcolor=fill,
            layer="below",
        )
        fig.add_annotation(
            x=(box["x0"] + box["x1"]) / 2.0,
            y=box["y1"] - 0.28,
            text=f"<b>{box['label']}</b>",
            showarrow=False,
            font=dict(size=13, color="#e2e8f0"),
        )

    # Router TX anchor coordinates (centered cleanly below Living Room header)
    rx_tx = (7.0, 5.95)
    bed_xy = (2.1, 1.85)
    bath_xy = (11.9, 1.85)

    if is_peer_local:
        # Dedicated peer_local ESP-NOW link: csi02 (Bathroom PEER TX) -> csi01 (Bedroom PEER RX)
        tag = str(bed_rec.get("csi_geometry_tag", "NO_CSI_FRAMES")) if bed_rec else "NO_CSI_FRAMES"
        line_color, fill_color, minor_r, pretty_tag = geom_styles.get(tag, geom_styles["NO_CSI_FRAMES"])

        ex, ey = _fresnel_ellipse_xy(bath_xy[0], bath_xy[1], bed_xy[0], bed_xy[1], minor_radius=minor_r)
        fig.add_trace(
            go.Scatter(
                x=ex,
                y=ey,
                mode="lines",
                fill="toself",
                fillcolor=fill_color,
                line=dict(color=line_color, width=2.4, dash="dot" if tag == "NO_CSI_FRAMES" else "solid"),
                name="Peer-Local Link: csi02 (TX) → csi01 (RX)",
                hoverinfo="skip",
                showlegend=False,
            )
        )
        fig.add_trace(
            go.Scatter(
                x=[bath_xy[0], bed_xy[0]],
                y=[bath_xy[1], bed_xy[1]],
                mode="lines",
                line=dict(color=line_color, width=2.8 if tag == "DIRECT_LOS_CROSSING" else 1.5, dash="dash"),
                hoverinfo="skip",
                showlegend=False,
            )
        )

        # Mid-hallway link status callout
        iz = bed_rec.get("instant_z") if bed_rec else None
        sz = bed_rec.get("static_z") if bed_rec else None
        if bed_rec and tag in ("DIRECT_LOS_CROSSING", "OFF_AXIS_MULTIPATH", "STATIONARY_PRESENCE"):
            intensity = max(float(iz or 0.0), float(sz or 0.0), 2.0)
            blob_size = min(58, max(28, int(20 + intensity * 3.0)))
            fig.add_trace(
                go.Scatter(
                    x=[7.0],
                    y=[2.55],
                    mode="markers",
                    marker=dict(size=blob_size, color=line_color, opacity=0.45, line=dict(color="#ffffff", width=1.5)),
                    hovertext=(
                        f"peer_local (csi02 TX → csi01 RX) | {pretty_tag}<br>"
                        f"instant_z={iz} | static_z={sz}<br>"
                        f"RSSI={bed_rec.get('rssi_dbm')} dBm (dev={bed_rec.get('rssi_dev_db')} dB)"
                    ),
                    hoverinfo="text",
                    showlegend=False,
                )
            )
            mid_label = f"<b>PEER-LOCAL: {pretty_tag}</b><br>z={intensity:.1f}"
        else:
            mid_label = f"<b>PEER-LOCAL LINK (csi02 TX → csi01 RX)</b><br>{pretty_tag} · 0% Living Room Bleed"
        fig.add_annotation(
            x=7.0,
            y=2.55,
            text=mid_label,
            showarrow=False,
            font=dict(size=11, color="#ffffff"),
            bgcolor="rgba(15, 23, 42, 0.80)",
            bordercolor=line_color,
            borderwidth=1,
            borderpad=4,
        )

        # csi01 (Bedroom PEER RX)
        bed_lwt = status_by_dev.get("csi01", "NO LWT")
        bed_hover = (
            f"<b>csi01 (bedroom · PEER RX)</b><br>"
            f"Topology: peer_local | Status: {bed_lwt} | State: {pretty_tag}<br>"
            f"instant_z: {iz} | static_z: {sz}<br>"
            f"RSSI: {bed_rec.get('rssi_dbm')} dBm (dev {bed_rec.get('rssi_dev_db')} dB)<br>"
            f"Frames/250ms: {bed_rec.get('csi_frames')} | sub_std: {bed_rec.get('subcarrier_std')}<br>"
            f"Last TS: {bed_rec.get('event_ts')}"
        )
        bed_label = (
            f"<b>csi01 (PEER RX)</b> [{bed_lwt}]<br>"
            f"{pretty_tag}<br>"
            f"RSSI {bed_rec.get('rssi_dbm')} dBm · z={iz}"
        )
        fig.add_trace(
            go.Scatter(
                x=[bed_xy[0]],
                y=[bed_xy[1]],
                mode="markers",
                marker=dict(size=18, color=line_color, symbol="diamond", line=dict(color="#ffffff", width=1.6)),
                hovertext=bed_hover,
                hoverinfo="text",
                showlegend=False,
            )
        )
        fig.add_annotation(
            x=bed_xy[0],
            y=bed_xy[1] - 0.85,
            text=bed_label,
            showarrow=False,
            font=dict(size=11, color="#f8fafc"),
            bgcolor="rgba(15, 23, 42, 0.72)",
            borderpad=4,
        )

        # csi02 (Bathroom PEER TX) — transmits 25 Hz ESP-NOW beacons, does not publish /csi
        bath_lwt = status_by_dev.get("csi02", "NO LWT")
        bath_hover = (
            f"<b>csi02 (bathroom · PEER TX)</b><br>"
            f"Topology: peer_local | Status: {bath_lwt}<br>"
            f"Role: 25 Hz HT20 MCS0 ESP-NOW Beacon Transmitter → csi01<br>"
            f"Note: Corridor/hallway CSI readings are published by csi01 (bedroom/csi01)."
        )
        bath_label = (
            f"<b>csi02 (PEER TX)</b> [{bath_lwt}]<br>"
            f"25 Hz ESP-NOW Beacon → csi01<br>"
            f"(CSI logged on bedroom/csi01)"
        )
        fig.add_trace(
            go.Scatter(
                x=[bath_xy[0]],
                y=[bath_xy[1]],
                mode="markers",
                marker=dict(size=18, color="#38bdf8", symbol="triangle-left", line=dict(color="#ffffff", width=1.6)),
                hovertext=bath_hover,
                hoverinfo="text",
                showlegend=False,
            )
        )
        fig.add_annotation(
            x=bath_xy[0],
            y=bath_xy[1] - 0.85,
            text=bath_label,
            showarrow=False,
            font=dict(size=11, color="#f8fafc"),
            bgcolor="rgba(15, 23, 42, 0.72)",
            borderpad=4,
        )
    else:
        # Phase 5 router_anchored fallback: draw dual Router -> csi01 & Router -> csi02 beams
        link_specs = [
            ("bedroom", "csi01", bed_xy),
            ("bathroom", "csi02", bath_xy),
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
                    line=dict(color=line_color, width=2.2, dash="dot" if tag == "NO_CSI_FRAMES" else "solid"),
                    name=f"Link: Router → {dev} ({loc})",
                    hoverinfo="skip",
                    showlegend=False,
                )
            )
            fig.add_trace(
                go.Scatter(
                    x=[rx_tx[0], nx],
                    y=[rx_tx[1], ny],
                    mode="lines",
                    line=dict(color=line_color, width=2.6 if tag == "DIRECT_LOS_CROSSING" else 1.3, dash="dash"),
                    hoverinfo="skip",
                    showlegend=False,
                )
            )

            if rec and tag in ("DIRECT_LOS_CROSSING", "OFF_AXIS_MULTIPATH", "STATIONARY_PRESENCE"):
                iz = rec.get("instant_z") or 0.0
                sz = rec.get("static_z") or 0.0
                intensity = max(float(iz), float(sz), 2.0)
                blob_size = min(58, max(28, int(20 + intensity * 3.0)))
                bx = 4.95 if loc == "bedroom" else 9.05
                by = 2.55 if tag == "DIRECT_LOS_CROSSING" else 2.20
                fig.add_trace(
                    go.Scatter(
                        x=[bx],
                        y=[by],
                        mode="markers",
                        marker=dict(size=blob_size, color=line_color, opacity=0.42, line=dict(color="#ffffff", width=1.5)),
                        hovertext=(
                            f"{dev} ({loc}) | {pretty_tag}<br>"
                            f"instant_z={rec.get('instant_z')} | static_z={rec.get('static_z')}<br>"
                            f"RSSI={rec.get('rssi_dbm')} dBm (dev={rec.get('rssi_dev_db')} dB)"
                        ),
                        hoverinfo="text",
                        showlegend=False,
                    )
                )
                fig.add_annotation(
                    x=bx,
                    y=by,
                    text=f"<b>{pretty_tag}</b><br>z={intensity:.1f}",
                    showarrow=False,
                    font=dict(size=11, color="#ffffff"),
                    bgcolor="rgba(15, 23, 42, 0.78)",
                    bordercolor=line_color,
                    borderwidth=1,
                    borderpad=4,
                )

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
                    mode="markers",
                    marker=dict(size=18, color=line_color, symbol="diamond", line=dict(color="#ffffff", width=1.6)),
                    hovertext=hover,
                    hoverinfo="text",
                    showlegend=False,
                )
            )
            fig.add_annotation(
                x=nx,
                y=ny - 0.85,
                text=label_txt,
                showarrow=False,
                font=dict(size=11, color="#f8fafc"),
                bgcolor="rgba(15, 23, 42, 0.72)",
                borderpad=4,
            )

    # Router Anchor + Living Room Nodes (widely spaced, zero text overlap)
    router_hover = (
        "Home 2.4 GHz Router (LAN MQTT only — not part of peer_local CSI beam)"
        if is_peer_local
        else "Home 2.4 GHz Router (Shared TX Anchor for Link 1 & Link 2)"
    )
    router_lbl = (
        "<b>2.4 GHz Wi-Fi Router</b> (LAN only)"
        if is_peer_local
        else "<b>2.4 GHz Wi-Fi Router</b> (TX Anchor)"
    )
    fig.add_trace(
        go.Scatter(
            x=[rx_tx[0]],
            y=[rx_tx[1]],
            mode="markers",
            marker=dict(size=20 if is_peer_local else 22, color="#64748b" if is_peer_local else "#3b82f6", symbol="star", line=dict(color="#ffffff", width=1.5)),
            hovertext=router_hover,
            hoverinfo="text",
            showlegend=False,
        )
    )
    fig.add_annotation(
        x=rx_tx[0],
        y=rx_tx[1] + 0.52,
        text=router_lbl,
        showarrow=False,
        font=dict(size=11, color="#93c5fd"),
    )

    s01_lwt = status_by_dev.get("sensor01", "n/a")
    c01_lwt = status_by_dev.get("cam01", "n/a")
    fig.add_trace(
        go.Scatter(
            x=[3.8, 10.2],
            y=[5.55, 5.55],
            mode="markers",
            marker=dict(size=16, color=["#f97316", "#8b5cf6"], symbol=["circle", "square"], line=dict(color="#ffffff", width=1.3)),
            hovertext=[f"sensor01 [{s01_lwt}] · {latest_living_state}", f"cam01 [{c01_lwt}] · YOLO On-Demand"],
            hoverinfo="text",
            showlegend=False,
        )
    )
    fig.add_annotation(
        x=3.8,
        y=4.85,
        text=f"<b>sensor01</b> [{s01_lwt}]<br>{latest_living_state}",
        showarrow=False,
        font=dict(size=11, color="#f8fafc"),
        bgcolor="rgba(15, 23, 42, 0.70)",
        borderpad=3,
    )
    fig.add_annotation(
        x=10.2,
        y=4.85,
        text=f"<b>cam01</b> [{c01_lwt}]<br>YOLO On-Demand",
        showarrow=False,
        font=dict(size=11, color="#f8fafc"),
        bgcolor="rgba(15, 23, 42, 0.70)",
        borderpad=3,
    )

    fig.update_layout(
        height=540,
        margin=dict(l=12, r=12, t=16, b=12),
        xaxis=dict(range=[0.0, 14.0], autorange=False, visible=False, fixedrange=True),
        yaxis=dict(range=[0.0, 7.6], autorange=False, visible=False, fixedrange=True),
        plot_bgcolor="#0f172a",
        paper_bgcolor="#0f172a",
    )
    return fig


def main() -> None:
    st.title("TillYes Home Guardian — Local Multimodal, Vision, CSI & Sensor Fusion Analytics")
    st.caption(
        "100% Local-First DuckDB Medallion (`bronze` → `silver` → `gold`) · "
        "Multisensor (`sensor01`) + Event-Triggered Local YOLO (`cam01`) + "
        "Multi-Room Wi-Fi CSI (`csi01`, `csi02`) + Phase 6 Transparent Rule-Based Fusion"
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
                    f"{counts.get('gold.fused_home_timeline', 0):,} Fused 1s · "
                    f"{counts.get('gold.fused_room_episodes', 0)} Episodes"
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
    k4.metric("YOLO Vision Checks", f"{vision_snaps}", delta=f"{vision_hits}/{vision_snaps} frames w/ person")
    k5.metric("False SOUND_DO Filtered", f"{int(counts_df['false_sound_events'].iloc[0]):,}")
    k6.metric("Ultrasonic Spikes Cleaned", f"{int(counts_df['spikes_removed'].iloc[0]):,}")

    tab1, tab2, tab3, tab4, tab5, tab6, tab7, tab8 = st.tabs(
        [
            "1. Occupancy & Telemetry",
            "2. Zone Transitions (Where?)",
            "3. False-Alarm & Filter Audit",
            "4. Device & LWT Health",
            "5. Vision Verification (YOLO)",
            "6. Wi-Fi CSI Room Map",
            "7. Sensor Fusion & Ablation",
            "8. Phase 7 ML & Camera-Free",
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
                owner_detected,
                guest_count,
                unverified_person_count,
                min_guests_implied,
                person_identities,
                owner_max_similarity,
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
                location, device_id, link_topology, event_ts, csi_frames, instant_delta, instant_z,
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

        if (
            not latest_csi_df.empty
            and "link_topology" in latest_csi_df.columns
            and (latest_csi_df["link_topology"].str.lower() == "peer_local").any()
        ):
            st.info(
                "**Active Topology: `peer_local` (`csi02` Bathroom PEER TX → `csi01` Bedroom PEER RX).** "
                "`csi02` transmits 25 Hz ESP-NOW beacons and does not publish `/csi` rows; all Bathroom ↔ Bedroom "
                "hallway activity is recorded under `bedroom / csi01` (with 0% Living Room bleed). Historical "
                "`bathroom / csi02` rows in DuckDB are from Phase 5 (`router_anchored`)."
            )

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

            # Whole-home room presence timeline + per-link 1m summary (kept strictly in sync)
            rollup_scope = st.radio(
                "1-Minute Rollup Scope",
                options=[
                    "All History (incl. Phase 5 router_anchored bathroom)",
                    "Active peer_local Window Only (csi02 TX → csi01 RX)",
                ],
                index=0,
                horizontal=True,
            )
            if rollup_scope.startswith("Active peer_local"):
                scope_filter = (
                    "WHERE window_start >= COALESCE("
                    "(SELECT MIN(date_trunc('minute', event_ts)) FROM silver.csi_readings WHERE link_topology = 'peer_local'), "
                    "TIMESTAMP '1970-01-01')"
                )
            else:
                scope_filter = ""

            room_df = query_df(
                db_path,
                f"""
                SELECT *
                FROM gold.room_presence_1m
                {scope_filter}
                ORDER BY window_start DESC, location
                LIMIT 600
                """,
            )
            csi_1m_df = query_df(
                db_path,
                f"""
                SELECT *
                FROM gold.csi_activity_1m
                {scope_filter}
                ORDER BY window_start DESC, location, device_id
                LIMIT 600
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
                    hm_df = room_df.copy().sort_values("window_start", ascending=True)
                    hm_df["status_num"] = hm_df["room_status"].map(status_code).fillna(0)
                    hm_df["minute_lbl"] = pd.to_datetime(hm_df["window_start"]).dt.strftime("%m-%d %H:%M")
                    ordered_mins = hm_df["minute_lbl"].drop_duplicates().tolist()
                    piv = hm_df.pivot_table(
                        index="location", columns="minute_lbl", values="status_num", aggfunc="max"
                    ).reindex(columns=ordered_mins)
                    fig_hm = px.imshow(
                        piv,
                        aspect="auto",
                        color_continuous_scale=[[0.0, "#1e293b"], [0.25, "#06b6d4"], [0.5, "#f59e0b"], [0.75, "#ef4444"], [1.0, "#10b981"]],
                        zmin=0,
                        zmax=4,
                        title="Room Activity Heatmap (Observed Minutes Only)",
                        labels={"x": "Observed Minute", "y": "Room", "color": "State"},
                    )
                    fig_hm.update_xaxes(type="category", nticks=8)
                    fig_hm.update_layout(height=280, margin=dict(l=10, r=10, t=40, b=10))
                    st.plotly_chart(fig_hm, use_container_width=True)
                    st.caption(
                        "Scale: 0 = Quiet · 1 = Stationary · 2 = Motion · 3 = Direct-LOS · 4 = Confirmed Multimodal "
                        "(offline overnight gaps omitted; under `peer_local`, Bathroom ↔ Bedroom hallway CSI logs under `bedroom`)."
                    )
                st.dataframe(room_df, use_container_width=True, hide_index=True)

            with col_c2:
                st.subheader("Per-Link 1-Minute CSI Rollups (`gold.csi_activity_1m`)")
                st.dataframe(csi_1m_df, use_container_width=True, hide_index=True)

    # -------------------------------------------------------------------------
    # TAB 7: Phase 6 Transparent Rule-Based Multimodal Sensor Fusion & Ablation
    # -------------------------------------------------------------------------
    with tab7:
        st.subheader("Phase 6 Transparent Rule-Based Multimodal Sensor Fusion (`gold.fused_home_timeline`)")
        st.info(
            "**100% Explainable & Parity-Verified (`fusion_rules.py` spec v1.0 ↔ DuckDB SQL):** "
            "Every 1-second decision emits an explicit `decision_rule` (`R0`–`R10`), discrete `evidence_tier` "
            "(zero fabricated confidence percentages), `lighting_regime`, `supporting_modalities`, and "
            "`conflicting_modalities`. Supports both `router_anchored` (Shared-Router-Apex & corridor-bleed "
            "suppression) and dedicated `peer_local` ESP32-to-ESP32 links."
        )

        if not (
            table_exists(db_path, "gold", "fused_home_timeline")
            and table_exists(db_path, "gold", "fused_room_episodes")
            and table_exists(db_path, "gold", "fusion_ablation_summary")
        ):
            st.warning(
                "Phase 6 fusion Gold tables are not built in this DuckDB file yet. "
                "Click **Rebuild Gold** in the left sidebar (or run `.venv/bin/python data_pipeline/build_medallion.py`)."
            )
        else:
            ab_all_df = query_df(
                db_path,
                """
                SELECT *
                FROM gold.fusion_ablation_summary
                """,
            )
            ep_df = query_df(
                db_path,
                """
                SELECT *
                FROM gold.fused_room_episodes
                ORDER BY episode_id DESC
                """,
            )

            all_slice = ab_all_df[ab_all_df["eval_slice"] == "all_observed_seconds"]
            fused_row = all_slice[all_slice["strategy"] == "fused_rule_baseline"]
            naive_row = all_slice[all_slice["strategy"] == "naive_unfused_all"]

            if not fused_row.empty and not naive_row.empty:
                f_rec = fused_row.iloc[0]
                n_rec = naive_row.iloc[0]
                fk1, fk2, fk3, fk4, fk5 = st.columns(5)
                fk1.metric(
                    "Fused 1 s Timeline",
                    f"{int(f_rec['evaluated_seconds']):,} s",
                    delta=f"{len(ep_df)} stitched episodes",
                )
                conflict_drop = int(n_rec["multi_room_conflict_seconds"]) - int(f_rec["multi_room_conflict_seconds"])
                fk2.metric(
                    "Multi-Room Conflicts",
                    f"{int(f_rec['multi_room_conflict_seconds']):,} s",
                    delta=f"-{conflict_drop} s vs naive unfused" if conflict_drop >= 0 else f"+{-conflict_drop} s",
                    delta_color="inverse" if conflict_drop < 0 else "normal",
                )
                fk3.metric(
                    "Corridor Bleed / Apex Resolved",
                    f"{int(f_rec['corridor_bleed_suppressed_seconds']):,} s",
                )
                fk4.metric(
                    "Static Drift Quarantined (R8c)",
                    f"{int(f_rec['ambiguous_drift_quarantined_seconds']):,} s",
                )
                fk5.metric(
                    "Multimodal Corroborated",
                    f"{int(f_rec['corroborated_multimodal_seconds']):,} s",
                    delta=f"+{int(f_rec['stationary_recovered_seconds']):,} s non-PIR recovered",
                )

            st.markdown("---")
            st.subheader("Single-Modality vs. Naive Unfused vs. Fused Rule Baseline (`gold.fusion_ablation_summary`)")
            slice_labels = {
                "all_observed_seconds": "All Observed Seconds",
                "three_board_overlap": "3-Board Simultaneous Overlap (sensor01 + csi01 + csi02)",
                "two_board_s01_csi02": "2-Board Overlap (sensor01 + csi02, csi01 offline)",
                "dark_or_dim_lighting": "Dark or Dim Lighting (< 20 lux)",
                "vision_online_sessions": "Vision Online Sessions (cam01 LWT online)",
            }
            avail_slices = list(ab_all_df["eval_slice"].unique())
            selected_slice = st.selectbox(
                "Evaluation Slice",
                options=avail_slices,
                format_func=lambda s: slice_labels.get(s, s),
                index=0,
            )
            slice_df = ab_all_df[ab_all_df["eval_slice"] == selected_slice].copy()

            ab_col1, ab_col2 = st.columns(2)
            with ab_col1:
                fig_ab_cov = go.Figure()
                fig_ab_cov.add_trace(
                    go.Bar(
                        x=slice_df["strategy"],
                        y=slice_df["active_seconds"],
                        name="Active Occupancy Seconds",
                        marker_color="#0284c7",
                        text=slice_df["active_seconds"],
                        textposition="auto",
                    )
                )
                fig_ab_cov.add_trace(
                    go.Bar(
                        x=slice_df["strategy"],
                        y=slice_df["stationary_recovered_seconds"],
                        name="Non-PIR Stationary / Multi-Room Recovered",
                        marker_color="#06b6d4",
                    )
                )
                fig_ab_cov.add_trace(
                    go.Bar(
                        x=slice_df["strategy"],
                        y=slice_df["dark_dim_active_seconds"],
                        name="Dark / Dim Active (< 20 lux)",
                        marker_color="#8b5cf6",
                    )
                )
                fig_ab_cov.update_layout(
                    barmode="group",
                    height=360,
                    title=f"Coverage & Blind-Spot Recovery — {slice_labels.get(selected_slice, selected_slice)}",
                    xaxis_title="Strategy",
                    yaxis_title="Seconds",
                    margin=dict(l=20, r=20, t=45, b=20),
                )
                st.plotly_chart(fig_ab_cov, use_container_width=True)

            with ab_col2:
                fig_ab_hyg = go.Figure()
                fig_ab_hyg.add_trace(
                    go.Bar(
                        x=slice_df["strategy"],
                        y=slice_df["multi_room_conflict_seconds"],
                        name="Multi-Room Conflicts (Unresolved)",
                        marker_color="#ef4444",
                    )
                )
                fig_ab_hyg.add_trace(
                    go.Bar(
                        x=slice_df["strategy"],
                        y=slice_df["corridor_bleed_suppressed_seconds"],
                        name="Corridor Bleed / Apex Resolved",
                        marker_color="#f59e0b",
                    )
                )
                fig_ab_hyg.add_trace(
                    go.Bar(
                        x=slice_df["strategy"],
                        y=slice_df["ambiguous_drift_quarantined_seconds"],
                        name="Static Drift Quarantined",
                        marker_color="#a855f7",
                    )
                )
                fig_ab_hyg.add_trace(
                    go.Bar(
                        x=slice_df["strategy"],
                        y=slice_df["corroborated_multimodal_seconds"],
                        name="Corroborated Multimodal (>= 2 Modalities)",
                        marker_color="#10b981",
                    )
                )
                fig_ab_hyg.update_layout(
                    barmode="group",
                    height=360,
                    title="Conflict Elimination, Drift Quarantine & Corroboration",
                    xaxis_title="Strategy",
                    yaxis_title="Seconds",
                    margin=dict(l=20, r=20, t=45, b=20),
                )
                st.plotly_chart(fig_ab_hyg, use_container_width=True)

            st.dataframe(slice_df, use_container_width=True, hide_index=True)

            st.markdown("---")
            rule_col1, rule_col2 = st.columns([1.2, 1.0])
            with rule_col1:
                st.subheader("Transparent Decision Rule Breakdown (`R0`–`R10`)")
                rule_df = query_df(
                    db_path,
                    """
                    SELECT
                        decision_rule,
                        evidence_tier,
                        dominant_room,
                        COUNT(*) AS seconds
                    FROM gold.fused_home_timeline
                    GROUP BY decision_rule, evidence_tier, dominant_room
                    ORDER BY seconds DESC
                    """,
                )
                if not rule_df.empty:
                    tier_colors = {
                        "CORROBORATED_MULTIMODAL": "#10b981",
                        "STRONG_SINGLE_MODALITY": "#0284c7",
                        "WEAK_OR_AMBIGUOUS": "#f59e0b",
                        "QUIET": "#64748b",
                        "NO_SENSORS_ONLINE": "#94a3b8",
                    }
                    fig_rules = px.bar(
                        rule_df.iloc[::-1],
                        x="seconds",
                        y="decision_rule",
                        color="evidence_tier",
                        color_discrete_map=tier_colors,
                        orientation="h",
                        hover_data=["dominant_room"],
                        title="1-Second Rule Firing Counts Colored by Honest Evidence Tier",
                        labels={"seconds": "Seconds", "decision_rule": "Decision Rule", "evidence_tier": "Evidence Tier"},
                    )
                    fig_rules.update_layout(height=420, margin=dict(l=10, r=20, t=40, b=20))
                    st.plotly_chart(fig_rules, use_container_width=True)

            with rule_col2:
                st.subheader("Router-CSI Bleed Audit & Lighting Context")
                csi_bleed_df = query_df(
                    db_path,
                    """
                    SELECT
                        CASE
                            WHEN decision_rule IN ('R1_LR_VISION_CONFIRMED', 'R2_LR_MULTIMODAL',
                                                   'R4b_LR_PIR_SUPPRESSES_CSI_BLEED', 'R5b_LR_STATIONARY_SUPPRESSES_CSI_BLEED')
                                THEN 'Living Room Corridor Bleed Suppressed'
                            WHEN decision_rule = 'R3_SHARED_ROUTER_APEX'
                                THEN 'Shared-Router-Apex (Living Room / Hall)'
                            WHEN decision_rule = 'R8c_CSI_STATIC_DRIFT_CANDIDATE'
                                THEN 'Uncorroborated Static Drift Quarantined'
                            WHEN dominant_room = 'bedroom' THEN 'Bedroom CSI Primary'
                            WHEN dominant_room = 'bathroom' THEN 'Bathroom CSI Primary'
                            ELSE dominant_room
                        END AS csi_outcome,
                        COUNT(*) AS seconds
                    FROM gold.fused_home_timeline
                    WHERE lr_online AND (bed_motion OR bed_stationary OR bath_motion OR bath_stationary)
                    GROUP BY 1
                    ORDER BY seconds DESC
                    """,
                )
                if not csi_bleed_df.empty:
                    fig_bleed = px.pie(
                        csi_bleed_df,
                        names="csi_outcome",
                        values="seconds",
                        hole=0.45,
                        title="How Active CSI Seconds Resolve When sensor01 Is Online",
                    )
                    fig_bleed.update_layout(height=260, margin=dict(l=10, r=10, t=40, b=10))
                    st.plotly_chart(fig_bleed, use_container_width=True)

                lux_audit_df = query_df(
                    db_path,
                    """
                    SELECT
                        lighting_regime,
                        COUNT(*) AS total_s,
                        COUNT(*) FILTER (WHERE dominant_room NOT IN ('none', 'unknown', 'ambiguous') AND fusion_state != 'AMBIENT_CANDIDATE') AS active_s,
                        COUNT(*) FILTER (WHERE cam_person_confirmed) AS vision_confirmed_s,
                        COUNT(*) FILTER (WHERE vision_context_degraded) AS cam_degraded_s
                    FROM gold.fused_home_timeline
                    GROUP BY lighting_regime
                    ORDER BY total_s DESC
                    """,
                )
                st.dataframe(lux_audit_df, use_container_width=True, hide_index=True)

            st.markdown("---")
            st.subheader("Stitched Whole-Home Fused Room Episodes (`gold.fused_room_episodes`)")
            if not ep_df.empty:
                ep_sum = (
                    ep_df.groupby("dominant_room", as_index=False)
                    .agg(
                        episodes=("episode_id", "count"),
                        total_duration_s=("duration_s", "sum"),
                        bleed_suppressed_s=("corridor_bleed_suppressed_seconds", "sum"),
                    )
                    .sort_values("total_duration_s", ascending=False)
                )
                fig_ep = px.bar(
                    ep_sum,
                    x="dominant_room",
                    y="total_duration_s",
                    text="episodes",
                    color="dominant_room",
                    title="Total Fused Dwell Time by Room (bar label = episode count)",
                    labels={"dominant_room": "Fused Room / Zone", "total_duration_s": "Total Duration (s)"},
                )
                fig_ep.update_layout(showlegend=False, height=300, margin=dict(l=20, r=20, t=40, b=20))
                st.plotly_chart(fig_ep, use_container_width=True)
                st.dataframe(ep_df, use_container_width=True, hide_index=True)
            else:
                st.write("No fused room episodes recorded yet.")

            st.markdown("---")
            st.subheader("Interactive 1-Second Decision & Conflict Explorer (`gold.fused_home_timeline`)")
            f_col1, f_col2, f_col3 = st.columns([1.0, 1.2, 1.0])
            rooms_avail = query_df(
                db_path, "SELECT DISTINCT dominant_room FROM gold.fused_home_timeline ORDER BY 1"
            )["dominant_room"].tolist()
            rules_avail = query_df(
                db_path, "SELECT DISTINCT decision_rule FROM gold.fused_home_timeline ORDER BY 1"
            )["decision_rule"].tolist()
            with f_col1:
                sel_rooms = st.multiselect("Filter Room", options=rooms_avail, default=[])
            with f_col2:
                sel_rules = st.multiselect("Filter Decision Rule", options=rules_avail, default=[])
            with f_col3:
                only_conflicts = st.checkbox(
                    "Only bleed / conflict / drift seconds",
                    value=True,
                )

            where_clauses: list[str] = []
            q_params: list = []
            if sel_rooms:
                placeholders = ", ".join(["?"] * len(sel_rooms))
                where_clauses.append(f"dominant_room IN ({placeholders})")
                q_params.extend(sel_rooms)
            if sel_rules:
                placeholders = ", ".join(["?"] * len(sel_rules))
                where_clauses.append(f"decision_rule IN ({placeholders})")
                q_params.extend(sel_rules)
            if only_conflicts:
                where_clauses.append(
                    "(corridor_bleed_suppressed OR shared_router_apex "
                    "OR len(conflicting_modalities) > 0 "
                    "OR decision_rule = 'R8c_CSI_STATIC_DRIFT_CANDIDATE')"
                )
            where_sql = ("WHERE " + " AND ".join(where_clauses)) if where_clauses else ""

            audit_rows_df = query_df(
                db_path,
                f"""
                SELECT
                    bucket_ts,
                    dominant_room,
                    fusion_state,
                    evidence_tier,
                    decision_rule,
                    lighting_regime,
                    supporting_modalities,
                    conflicting_modalities,
                    corridor_bleed_suppressed,
                    lr_pir,
                    lr_ultrasonic_near,
                    lr_light_lux,
                    cam_person_confirmed,
                    bed_motion,
                    bath_motion,
                    bed_stationary,
                    bath_stationary,
                    available_modalities
                FROM gold.fused_home_timeline
                {where_sql}
                ORDER BY bucket_ts DESC
                LIMIT 250
                """,
                q_params or None,
            )
            st.caption(f"Showing up to 250 newest matching 1-second rows ({len(audit_rows_df)} returned).")
            st.dataframe(audit_rows_df, use_container_width=True, hide_index=True)

            st.markdown("---")
            st.subheader("Ground-Truth Walk-Test Evaluation (`gold.fusion_eval_summary` & `gold.fusion_eval_by_scenario`)")
            try:
                eval_sum_df = query_df(db_path, "SELECT * FROM gold.fusion_eval_summary")
                eval_scen_df = query_df(db_path, "SELECT * FROM gold.fusion_eval_by_scenario")
            except Exception:
                eval_sum_df = pd.DataFrame()
                eval_scen_df = pd.DataFrame()

            if eval_sum_df.empty:
                st.info(
                    "No labeled walk-test sessions recorded yet. Record a hands-free 3-minute walk-test to "
                    "populate honest TP/FP/FN/TN, Precision, Recall, F1, False-Alarm Rate, and Room Accuracy:\n\n"
                    "```\n.venv/bin/python data_pipeline/label_session.py --guided --speak --topology peer_local\n```"
                )
            else:
                st.dataframe(eval_sum_df, use_container_width=True, hide_index=True)
                if not eval_scen_df.empty:
                    piv = eval_scen_df.pivot(
                        index=["scenario_code", "expected_room", "labeled_seconds"],
                        columns="strategy",
                        values="scenario_correct_pct",
                    ).reset_index()
                    st.markdown("**Per-Scenario Correctness (%) — Single Modalities vs. Fused Rule Baseline**")
                    st.dataframe(piv, use_container_width=True, hide_index=True)

    # -------------------------------------------------------------------------
    # TAB 8: Phase 7 Local Multimodal ML & Camera-Free Ablation
    # -------------------------------------------------------------------------
    with tab8:
        st.subheader("Phase 7 — Local Multimodal ML vs. Phase 6 Rules & Camera-Free Ablation")
        st.caption(
            "Strictly leak-free Leave-One-Session-Out (LOSO) evaluation on 1 s / 3 s / 5 s causal windows "
            "from DuckDB Silver tables. All preprocessing fits strictly inside each training fold; "
            "`camera_free` excludes every `cam_*` column."
        )

        if st.button("Re-run Phase 7 LOSO Benchmark & Refresh Gold Tables"):
            with st.spinner("Running leak-free Leave-One-Session-Out ML benchmark..."):
                try:
                    from ml.features import load_labeled_feature_dataset
                    from ml.train_eval import run_loso_benchmark, write_results_to_duckdb

                    feat_df = load_labeled_feature_dataset(db_path, topology="peer_local")
                    res = run_loso_benchmark(feat_df)
                    write_results_to_duckdb(res, db_path)
                    st.success(
                        f"Rebuilt 7 Phase 7 Gold tables across {len(feat_df)} labeled seconds "
                        f"({feat_df['session_id'].nunique()} sessions)."
                    )
                except Exception as exc:
                    st.error(f"Phase 7 benchmark failed: {exc}")

        if not table_exists(db_path, "gold", "ml_eval_summary"):
            st.info(
                "No Phase 7 ML evaluation tables found in DuckDB yet. Run:\n\n"
                "```\n.venv/bin/python ml/train_eval.py --write-duckdb\n```"
            )
        else:
            ml_sum_df = query_df(db_path, "SELECT * FROM gold.ml_eval_summary")
            ml_sess_df = query_df(db_path, "SELECT * FROM gold.ml_eval_by_session")
            ml_scen_df = query_df(db_path, "SELECT * FROM gold.ml_eval_by_scenario")
            ml_light_df = query_df(db_path, "SELECT * FROM gold.ml_eval_by_lighting")
            ml_cm_df = query_df(db_path, "SELECT * FROM gold.ml_confusion_matrix")
            ml_imp_df = query_df(db_path, "SELECT * FROM gold.ml_feature_importance")
            ml_fail_df = query_df(db_path, "SELECT * FROM gold.ml_failure_cases")

            room3_df = ml_sum_df[ml_sum_df["task"] == "room_3class"].copy()
            if not room3_df.empty:
                rule_rows = room3_df[room3_df["model_name"] == "phase6_rules"]
                cf_rows = room3_df[room3_df["feature_set"] == "camera_free"].sort_values(
                    ["room_macro_f1_pct", "f1_pct"], ascending=[False, False]
                )
                full_rows = room3_df[room3_df["feature_set"] == "full_multimodal"].sort_values(
                    ["room_macro_f1_pct", "f1_pct"], ascending=[False, False]
                )

                rule_f1 = float(rule_rows["f1_pct"].iloc[0]) if not rule_rows.empty else 0.0
                rule_racc = float(rule_rows["room_accuracy_pct"].iloc[0]) if not rule_rows.empty else 0.0
                rule_fpr = float(rule_rows["false_alarm_rate_pct"].iloc[0]) if not rule_rows.empty else 0.0

                best_cf = cf_rows.iloc[0] if not cf_rows.empty else None
                best_full = full_rows.iloc[0] if not full_rows.empty else None

                m1, m2, m3, m4, m5 = st.columns(5)
                if best_cf is not None:
                    cf_f1 = float(best_cf["f1_pct"])
                    cf_racc = float(best_cf["room_accuracy_pct"])
                    cf_mf1 = float(best_cf["room_macro_f1_pct"])
                    cf_fpr = float(best_cf["false_alarm_rate_pct"])
                    m1.metric(
                        f"Best Camera-Free ({best_cf['model_name']})",
                        f"{cf_racc:.1f}% RoomAcc",
                        delta=f"{cf_racc - rule_racc:+.1f} pts vs Rules",
                    )
                    m2.metric("Camera-Free Occ F1", f"{cf_f1:.1f}%", delta=f"{cf_f1 - rule_f1:+.1f} pts vs Rules")
                    m3.metric("Camera-Free Macro-F1", f"{cf_mf1:.1f}%")
                    if best_full is not None:
                        tax = cf_racc - float(best_full["room_accuracy_pct"])
                        m4.metric(
                            "Camera-Free vs Full (RoomAcc)",
                            f"{tax:+.1f} pts",
                            delta=f"Full {float(best_full['room_accuracy_pct']):.1f}% ({best_full['model_name']})",
                        )
                    m5.metric(
                        "Empty False-Alarm Rate (FPR)",
                        f"{cf_fpr:.1f}%",
                        delta=f"Rules {rule_fpr:.1f}% (lower is better)",
                        delta_color="inverse",
                    )

                st.markdown("---")
                c_left, c_right = st.columns([1.25, 1.0])
                with c_left:
                    st.markdown("**Rules vs. Full Multimodal vs. Camera-Free ML (Out-of-Fold)**")
                    plot_df = room3_df[
                        room3_df["feature_set"].isin(["fused_rule_baseline", "camera_free", "full_multimodal"])
                    ].copy()
                    plot_df["label"] = plot_df["model_name"] + " (" + plot_df["feature_set"] + ")"
                    fig_ml = go.Figure()
                    fig_ml.add_trace(
                        go.Bar(x=plot_df["label"], y=plot_df["f1_pct"], name="Occupancy F1 (%)", marker_color="#0ea5e9")
                    )
                    fig_ml.add_trace(
                        go.Bar(
                            x=plot_df["label"],
                            y=plot_df["room_accuracy_pct"],
                            name="Room Accuracy (%)",
                            marker_color="#10b981",
                        )
                    )
                    fig_ml.add_trace(
                        go.Bar(
                            x=plot_df["label"],
                            y=plot_df["room_macro_f1_pct"],
                            name="Room Macro-F1 (%)",
                            marker_color="#8b5cf6",
                        )
                    )
                    fig_ml.add_trace(
                        go.Bar(
                            x=plot_df["label"],
                            y=plot_df["false_alarm_rate_pct"],
                            name="False-Alarm Rate (%)",
                            marker_color="#ef4444",
                        )
                    )
                    fig_ml.update_layout(
                        barmode="group",
                        height=380,
                        yaxis_title="Percent (%)",
                        yaxis_range=[0, 105],
                        margin=dict(l=20, r=20, t=25, b=80),
                    )
                    st.plotly_chart(fig_ml, use_container_width=True)

                with c_right:
                    st.markdown("**3×3 Out-of-Fold Confusion Matrix (Seconds)**")
                    if not ml_cm_df.empty:
                        cm_opts = (
                            ml_cm_df[["model_name", "feature_set"]]
                            .drop_duplicates()
                            .assign(lbl=lambda d: d["model_name"] + " (" + d["feature_set"] + ")")
                        )
                        sel_cm_lbl = st.selectbox("Confusion Matrix Model", options=cm_opts["lbl"].tolist(), index=0)
                        sel_row = cm_opts[cm_opts["lbl"] == sel_cm_lbl].iloc[0]
                        sub_cm = ml_cm_df[
                            (ml_cm_df["model_name"] == sel_row["model_name"])
                            & (ml_cm_df["feature_set"] == sel_row["feature_set"])
                        ]
                        order = ["none", "livingroom", "bedroom_or_bathroom"]
                        mat = sub_cm.pivot(index="true_room", columns="pred_room", values="seconds").reindex(
                            index=order, columns=order, fill_value=0
                        )
                        fig_cm = px.imshow(
                            mat,
                            text_auto=True,
                            color_continuous_scale="Blues",
                            labels=dict(x="Predicted Room", y="True Ground-Truth Room", color="Seconds"),
                            aspect="auto",
                        )
                        fig_cm.update_layout(height=320, margin=dict(l=20, r=20, t=20, b=20))
                        st.plotly_chart(fig_cm, use_container_width=True)

                st.markdown("**Full Out-of-Fold Modality Ablation Scorecard (`gold.ml_eval_summary`)**")
                st.dataframe(ml_sum_df, use_container_width=True, hide_index=True)

                st.markdown("---")
                p_col1, p_col2 = st.columns([1.15, 1.0])
                with p_col1:
                    st.markdown("**Held-Out Permutation Feature Importance (`gold.ml_feature_importance`)**")
                    if not ml_imp_df.empty:
                        imp_opts = (
                            ml_imp_df[["model_name", "feature_set"]]
                            .drop_duplicates()
                            .assign(lbl=lambda d: d["model_name"] + " (" + d["feature_set"] + ")")
                        )
                        default_imp_idx = 0
                        if best_cf is not None:
                            target_lbl = f"{best_cf['model_name']} (camera_free)"
                            if target_lbl in imp_opts["lbl"].tolist():
                                default_imp_idx = imp_opts["lbl"].tolist().index(target_lbl)
                        sel_imp_lbl = st.selectbox("Feature Importance Model", options=imp_opts["lbl"].tolist(), index=default_imp_idx)
                        sel_imp = imp_opts[imp_opts["lbl"] == sel_imp_lbl].iloc[0]
                        top_imp = (
                            ml_imp_df[
                                (ml_imp_df["model_name"] == sel_imp["model_name"])
                                & (ml_imp_df["feature_set"] == sel_imp["feature_set"])
                            ]
                            .sort_values("perm_f1_macro_drop", ascending=False)
                            .head(12)
                        )
                        mod_colors = {
                            "wifi_csi_peer_local": "#8b5cf6",
                            "sensor01_livingroom": "#0ea5e9",
                            "vision_cam01": "#10b981",
                        }
                        fig_imp = px.bar(
                            top_imp.iloc[::-1],
                            x="perm_f1_macro_drop",
                            y="feature_name",
                            color="modality",
                            color_discrete_map=mod_colors,
                            orientation="h",
                            labels={"perm_f1_macro_drop": "Mean Held-Out Macro-F1 Drop", "feature_name": "Feature"},
                        )
                        fig_imp.update_layout(height=360, margin=dict(l=10, r=20, t=20, b=20))
                        st.plotly_chart(fig_imp, use_container_width=True)

                with p_col2:
                    st.markdown("**Per-Held-Out-Session & Lighting Regime Generalization**")
                    if not ml_sess_df.empty and best_cf is not None:
                        focus_sess = ml_sess_df[
                            (ml_sess_df["model_name"] == "phase6_rules")
                            | (
                                (ml_sess_df["model_name"] == best_cf["model_name"])
                                & (ml_sess_df["feature_set"].isin(["camera_free", "full_multimodal"]))
                            )
                        ][["session_id", "model_name", "feature_set", "f1_pct", "false_alarm_rate_pct", "room_accuracy_pct", "room_macro_f1_pct"]]
                        st.dataframe(focus_sess, use_container_width=True, hide_index=True)
                    if not ml_light_df.empty and best_cf is not None:
                        st.markdown("**Lighting Regime Slice (`LIT` / `DIM` / `PITCH_DARK`)**")
                        focus_light = ml_light_df[
                            (ml_light_df["model_name"] == "phase6_rules")
                            | (
                                (ml_light_df["model_name"] == best_cf["model_name"])
                                & (ml_light_df["feature_set"].isin(["camera_free", "full_multimodal"]))
                            )
                        ][["lighting_regime", "labeled_seconds", "model_name", "feature_set", "f1_pct", "false_alarm_rate_pct", "room_accuracy_pct"]]
                        st.dataframe(focus_light, use_container_width=True, hide_index=True)

                st.markdown("---")
                st.markdown("**Per-Scenario Correctness (%) — Rules vs. ML Models**")
                if not ml_scen_df.empty:
                    sc_piv = ml_scen_df.assign(
                        col=lambda d: d["model_name"] + ":" + d["feature_set"]
                    ).pivot_table(
                        index=["scenario_code", "expected_room", "labeled_seconds"],
                        columns="col",
                        values="scenario_correct_pct",
                    ).reset_index()
                    st.dataframe(sc_piv, use_container_width=True, hide_index=True)

                st.markdown("**Failure-Case Audit (`gold.ml_failure_cases` — Best Camera-Free ML)**")
                if not ml_fail_df.empty:
                    fail_grp = (
                        ml_fail_df.groupby(["scenario_code", "error_type", "true_room", "pred_room"], as_index=False)
                        .size()
                        .rename(columns={"size": "seconds"})
                        .sort_values("seconds", ascending=False)
                    )
                    st.dataframe(fail_grp, use_container_width=True, hide_index=True)
                    with st.expander(f"Inspect all {len(ml_fail_df)} individual failure seconds"):
                        st.dataframe(ml_fail_df, use_container_width=True, hide_index=True)
                else:
                    st.success("Zero failure seconds recorded for the top camera-free model.")


if __name__ == "__main__":
    main()
