#!/usr/bin/env python3
"""TillYes Home Guardian — Phase 5 Real-Time Multi-Room Movement & Fresnel CSI Server.

100% local-first, sub-second (~250 ms) real-time visualization:
  - Subscribes directly to local Mosquitto (`home/#`) for all 4 boards:
      * livingroom/sensor01 (PIR, ultrasonic, lux, acoustic)
      * livingroom/cam01    (event-triggered YOLO vision detections)
      * bedroom/csi01       (4 Hz Wi-Fi CSI features)
      * bathroom/csi02      (4 Hz Wi-Fi CSI features)
      * home/+/+/status     (LWT online/offline lifecycle)
  - Runs the online equivalent of Silver CSI filtering (3-sample median, trailing
    35th-percentile quiet baseline, MAD-scaled unclipped robust z-scores, hysteresis,
    and CSI x RSSI geometry tagging) directly in RAM with ~250 ms latency.
  - Estimates a transparent, weighted 2D movement blob + breadcrumb trail across
    rooms and streams state over Server-Sent Events (`/stream`) to
    http://127.0.0.1:8769/.

Usage:
  .venv/bin/python dashboard/csi_room_map_server.py --broker 192.168.0.24 --http-port 8769
"""

from __future__ import annotations

import argparse
import collections
import datetime
import http.server
import json
import math
import pathlib
import queue
import signal
import socketserver
import statistics
import sys
import threading
import time
from typing import Any

import paho.mqtt.client as mqtt

REPO_ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from data_pipeline.fusion_rules import (  # noqa: E402
    CSI_FRESH_S,
    CSI_STATIONARY_HOLD_WINDOW_S,
    PIR_CAUSAL_HOLD_S,
    ROUTER_APEX_WINDOW_S,
    SENSOR01_FRESH_S,
    VISION_CAUSAL_HOLD_S,
    LINK_TOPOLOGY_ROUTER,
    FusionInputs,
    evaluate_fusion_snapshot,
    is_router_anchored,
)

DEFAULT_HTML_PATH = pathlib.Path(__file__).resolve().parent / "csi_room_map.html"


def _quantile(sorted_vals: list[float], q: float) -> float:
    """Linear-interpolated quantile matching DuckDB QUANTILE_CONT."""
    n = len(sorted_vals)
    if n == 0:
        return 0.0
    if n == 1:
        return sorted_vals[0]
    pos = max(0.0, min(1.0, q)) * (n - 1)
    lo = int(math.floor(pos))
    hi = min(n - 1, lo + 1)
    frac = pos - lo
    return sorted_vals[lo] * (1.0 - frac) + sorted_vals[hi] * frac


class OnlineCsiNodeState:
    """Real-time online Silver CSI filter matching data_pipeline/transform.sql."""

    def __init__(self, location: str, device_id: str) -> None:
        self.location = location
        self.device_id = device_id
        self.reset_baselines()
        self.online: bool | None = None
        self.ip: str = ""
        self.chip: str = ""
        self.role: str = ""
        self.tx_hz: float | None = None
        self.link_topology: str = LINK_TOPOLOGY_ROUTER
        self.last_seen_epoch: float = 0.0

    def reset_baselines(self) -> None:
        self._raw_instant: collections.deque[float] = collections.deque(maxlen=3)
        self._raw_static: collections.deque[float] = collections.deque(maxlen=3)
        self._raw_rssi: collections.deque[float] = collections.deque(maxlen=3)

        # Trailing ~2.5 min (600 x 250 ms) quiet baseline windows
        self._hist_instant: collections.deque[float] = collections.deque(maxlen=600)
        self._hist_static: collections.deque[float] = collections.deque(maxlen=600)
        self._hist_rssi: collections.deque[float] = collections.deque(maxlen=600)

        self._recent_high: collections.deque[bool] = collections.deque(maxlen=4)
        self._prev_raw_stationary: bool = False

        self.instant_delta: float = 0.0
        self.static_delta: float = 0.0
        self.instant_z: float = 0.0
        self.static_z: float = 0.0
        self.rssi_dbm: float | None = None
        self.rssi_baseline: float | None = None
        self.rssi_dev_db: float = 0.0
        self.rssi_span: int = 0
        self.csi_frames: int = 0
        self.subcarrier_std: float = 0.0
        self.band_low: float = 1.0
        self.band_mid: float = 1.0
        self.band_high: float = 1.0
        self.baseline_ready: bool = False
        self.is_motion: bool = False
        self.is_stationary: bool = False
        self.geometry_tag: str = "NO_CSI_FRAMES"
        self.activity_energy: float = 0.0
        self.last_active_epoch: float = 0.0
        self.last_motion_epoch: float = 0.0
        self.last_clean_entry_epoch: float = 0.0
        self.history: collections.deque[dict[str, Any]] = collections.deque(maxlen=240)

    def ingest_csi(self, payload: dict[str, Any], now_epoch: float) -> dict[str, Any]:
        self.last_seen_epoch = now_epoch
        if self.online is None:
            self.online = True

        csi_frames = int(payload.get("csi_frames") or 0)
        self.csi_frames = csi_frames
        self.baseline_ready = bool(payload.get("baseline_ready", False))
        if payload.get("link_topology"):
            new_topo = str(payload["link_topology"]).strip().lower()
            if new_topo != self.link_topology:
                self.link_topology = new_topo
                self.reset_baselines()

        inst = payload.get("instant_delta")
        stat = payload.get("static_delta")
        rssi = payload.get("rssi_dbm")
        self.rssi_span = int(payload.get("rssi_span") or 0)

        if payload.get("subcarrier_std") is not None:
            self.subcarrier_std = float(payload["subcarrier_std"])
        if payload.get("band_low") is not None:
            self.band_low = float(payload["band_low"])
        if payload.get("band_mid") is not None:
            self.band_mid = float(payload["band_mid"])
        if payload.get("band_high") is not None:
            self.band_high = float(payload["band_high"])

        if csi_frames <= 0 or inst is None or stat is None or rssi is None:
            self.geometry_tag = "NO_CSI_FRAMES"
            self.is_motion = False
            self.is_stationary = False
            if rssi is not None:
                self.rssi_dbm = float(rssi)
            return self.to_dict(now_epoch)

        inst_f = float(inst)
        stat_f = float(stat)
        rssi_f = float(rssi)

        self._raw_instant.append(inst_f)
        self._raw_static.append(stat_f)
        self._raw_rssi.append(rssi_f)

        inst_med = float(statistics.median(self._raw_instant))
        stat_med = float(statistics.median(self._raw_static))
        rssi_med = float(statistics.median(self._raw_rssi))

        self._hist_instant.append(inst_med)
        self._hist_static.append(stat_med)
        self._hist_rssi.append(rssi_med)

        s_inst = sorted(self._hist_instant)
        s_stat = sorted(self._hist_static)
        s_rssi = sorted(self._hist_rssi)

        inst_base = _quantile(s_inst, 0.35)
        stat_base = _quantile(s_stat, 0.35)
        rssi_base = _quantile(s_rssi, 0.50)

        inst_mad = statistics.median([abs(v - inst_base) for v in self._hist_instant])
        stat_mad = statistics.median([abs(v - stat_base) for v in self._hist_static])

        inst_scale = max(1.4826 * inst_mad, 0.012)
        stat_scale = max(1.4826 * stat_mad, 0.015)

        inst_z = round((inst_med - inst_base) / inst_scale, 2)
        stat_z = round((stat_med - stat_base) / stat_scale, 2)
        rssi_dev = round(rssi_med - rssi_base, 2)

        raw_high = self.baseline_ready and (inst_z >= 3.5 or inst_med >= 0.14)
        raw_low = self.baseline_ready and (inst_z >= 2.0 or inst_med >= 0.09)
        # Raised to static_z >= 3.5 & static_delta >= 0.14 to reject classic-ESP32 quiet drift (p75 ~ 0.10)
        raw_stat = self.baseline_ready and (stat_z >= 3.5 and stat_med >= 0.14)

        is_motion = raw_high or (raw_low and any(self._recent_high))
        is_stationary = (not is_motion) and raw_stat and self._prev_raw_stationary

        self._recent_high.append(raw_high)
        self._prev_raw_stationary = raw_stat

        if not self.baseline_ready:
            tag = "WARMUP"
        elif is_motion and (abs(rssi_dev) >= 2.5 or self.rssi_span >= 3):
            tag = "DIRECT_LOS_CROSSING"
        elif is_motion:
            tag = "OFF_AXIS_MULTIPATH"
        elif is_stationary:
            tag = "STATIONARY_PRESENCE"
        else:
            tag = "QUIET"

        self.instant_delta = round(inst_med, 4)
        self.static_delta = round(stat_med, 4)
        self.instant_z = inst_z
        self.static_z = stat_z
        self.rssi_dbm = round(rssi_med, 1)
        self.rssi_baseline = round(rssi_base, 1)
        self.rssi_dev_db = rssi_dev
        self.is_motion = is_motion
        self.is_stationary = is_stationary
        self.geometry_tag = tag
        if is_motion:
            self.last_motion_epoch = now_epoch

        # Smooth activity energy (fast attack, smooth decay) for spatial room weighting
        if tag == "DIRECT_LOS_CROSSING":
            target_e = min(10.0, max(4.0, inst_z * 1.15))
            self.last_active_epoch = now_epoch
        elif tag == "OFF_AXIS_MULTIPATH":
            target_e = min(7.5, max(2.8, inst_z * 0.9))
            self.last_active_epoch = now_epoch
        elif tag == "STATIONARY_PRESENCE":
            target_e = min(4.2, max(1.6, stat_z * 0.35))
            self.last_active_epoch = now_epoch
        else:
            target_e = max(0.0, (inst_z - 1.5) * 0.25)

        alpha = 0.55 if target_e > self.activity_energy else 0.18
        self.activity_energy = round(self.activity_energy * (1.0 - alpha) + target_e * alpha, 3)

        self.history.append(
            {
                "t": round(now_epoch, 2),
                "iz": inst_z,
                "sz": stat_z,
                "rssi": round(rssi_med, 1),
                "tag": tag,
            }
        )
        return self.to_dict(now_epoch)

    def to_dict(self, now_epoch: float) -> dict[str, Any]:
        age_s = round(now_epoch - self.last_seen_epoch, 1) if self.last_seen_epoch > 0 else None
        # Decay energy cleanly if no fresh packet arrived recently
        decayed_e = self.activity_energy
        if age_s is not None and age_s > 2.0:
            decayed_e = round(decayed_e * math.exp(-(age_s - 2.0) / 3.0), 3)
        return {
            "location": self.location,
            "device_id": self.device_id,
            "online": bool(self.online) if self.online is not None else False,
            "ip": self.ip,
            "chip": self.chip,
            "age_s": age_s,
            "csi_frames": self.csi_frames,
            "fps_est": round(self.csi_frames * 4.0, 1),
            "baseline_ready": self.baseline_ready,
            "instant_delta": self.instant_delta,
            "static_delta": self.static_delta,
            "instant_z": self.instant_z,
            "static_z": self.static_z,
            "rssi_dbm": self.rssi_dbm,
            "rssi_baseline": self.rssi_baseline,
            "rssi_dev_db": self.rssi_dev_db,
            "rssi_span": self.rssi_span,
            "subcarrier_std": round(self.subcarrier_std, 3),
            "band_low": round(self.band_low, 3),
            "band_mid": round(self.band_mid, 3),
            "band_high": round(self.band_high, 3),
            "geometry_tag": self.geometry_tag,
            "link_topology": self.link_topology,
            "role": self.role,
            "tx_hz": self.tx_hz,
            "energy": decayed_e,
        }


class RealtimeRoomTracker:
    """Thread-safe multimodal real-time state across livingroom, bedroom, and bathroom."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.csi_nodes: dict[str, OnlineCsiNodeState] = {
            "bedroom/csi01": OnlineCsiNodeState("bedroom", "csi01"),
            "bathroom/csi02": OnlineCsiNodeState("bathroom", "csi02"),
        }

        # Living room sensor01 + cam01 state
        self.sensor01: dict[str, Any] = {
            "online": False,
            "ip": "",
            "pir": False,
            "last_pir_epoch": 0.0,
            "distance_cm": None,
            "wall_baseline_cm": 220.0,
            "is_near_zone": False,
            "light_lux": None,
            "sound_p2p": 0,
            "rssi_dbm": None,
            "last_seen_epoch": 0.0,
            "last_acoustic_epoch": 0.0,
            "last_lux_event_epoch": 0.0,
            "last_event": None,
            "energy": 0.0,
        }
        self._dist_hist: collections.deque[float] = collections.deque(maxlen=240)
        self.cam01: dict[str, Any] = {
            "online": False,
            "ip": "",
            "last_seen_epoch": 0.0,
            "person_detected": False,
            "person_count": 0,
            "owner_detected": False,
            "guest_count": 0,
            "unverified_person_count": 0,
            "person_identities": [],
            "max_person_conf": None,
            "cx": None,
            "cy": None,
            "last_vision_epoch": 0.0,
            "last_person_confirmed_epoch": 0.0,
            "last_no_person_epoch": 0.0,
        }

        # Smooth 2D tracker position in normalized floorplan coordinates (0..10 x 0..7)
        self.pos_x: float = 5.0
        self.pos_y: float = 5.0
        self.has_fix: bool = False
        self.uncertainty_r: float = 1.6
        self.estimated_zone: str = "QUIET"
        self.prev_zone: str = "QUIET"
        self.trail: collections.deque[dict[str, Any]] = collections.deque(maxlen=70)
        self.events: collections.deque[dict[str, Any]] = collections.deque(maxlen=40)
        self._seq: int = 0

    def recalibrate(self) -> None:
        with self._lock:
            for node in self.csi_nodes.values():
                node.reset_baselines()
            self._dist_hist.clear()
            self.trail.clear()
            self._push_event("SYSTEM", "Quiet baselines recalibrated", "info")

    def clear_trail(self) -> None:
        with self._lock:
            self.trail.clear()

    def _push_event(self, zone: str, text: str, level: str = "info") -> None:
        now_local = datetime.datetime.now().astimezone().strftime("%H:%M:%S")
        self.events.appendleft(
            {
                "time": now_local,
                "zone": zone,
                "text": text,
                "level": level,
            }
        )

    def handle_mqtt(self, topic: str, payload: dict[str, Any]) -> None:
        now = time.time()
        parts = topic.split("/")
        if len(parts) < 4:
            return
        location, device_id, channel = parts[1], parts[2], parts[3]

        with self._lock:
            if channel == "status":
                online = str(payload.get("status", "")).lower() == "online"
                ip = str(payload.get("ip") or "")
                chip = str(payload.get("chip") or "")
                if device_id == "sensor01":
                    self.sensor01["online"] = online
                    if ip:
                        self.sensor01["ip"] = ip
                elif device_id == "cam01":
                    self.cam01["online"] = online
                    if ip:
                        self.cam01["ip"] = ip
                elif device_id.startswith("csi") or str(payload.get("role", "")).lower().startswith("wifi_csi"):
                    key = f"{location}/{device_id}"
                    node = self.csi_nodes.setdefault(key, OnlineCsiNodeState(location, device_id))
                    prev_online = node.online
                    node.online = online
                    if ip:
                        node.ip = ip
                    if chip:
                        node.chip = chip
                    role_val = str(payload.get("role") or "").strip().lower()
                    if role_val:
                        node.role = role_val
                    if payload.get("tx_hz") is not None:
                        try:
                            node.tx_hz = float(payload["tx_hz"])
                        except (TypeError, ValueError):
                            pass
                    if payload.get("link_topology"):
                        new_topo = str(payload["link_topology"]).strip().lower()
                        if new_topo != node.link_topology:
                            node.link_topology = new_topo
                            node.reset_baselines()
                    if node.role == "wifi_csi_peer_tx":
                        node.is_motion = False
                        node.is_stationary = False
                        node.activity_energy = 0.0
                        node.geometry_tag = "PEER_TX_ACTIVE" if online else "NO_CSI_FRAMES"
                        if online:
                            node.last_seen_epoch = now
                    if prev_online is not None and prev_online != online:
                        self._push_event(
                            location.upper(),
                            f"{device_id} {'ONLINE (' + ip + ')' if online else 'OFFLINE (LWT)'}",
                            "good" if online else "warn",
                        )

            elif channel == "csi":
                key = f"{location}/{device_id}"
                node = self.csi_nodes.setdefault(key, OnlineCsiNodeState(location, device_id))
                prev_tag = node.geometry_tag
                node.ingest_csi(payload, now)
                if node.is_motion:
                    s01_fresh = (
                        self.sensor01["last_seen_epoch"] > 0
                        and (now - self.sensor01["last_seen_epoch"]) <= SENSOR01_FRESH_S
                    )
                    lr_pir_recent = s01_fresh and (
                        self.sensor01["pir"]
                        or (
                            self.sensor01["last_pir_epoch"] > 0
                            and (now - self.sensor01["last_pir_epoch"]) <= PIR_CAUSAL_HOLD_S
                        )
                    )
                    lr_us_recent = s01_fresh and bool(self.sensor01["is_near_zone"])
                    cam_recent = (
                        self.cam01["last_person_confirmed_epoch"] > 0
                        and (now - self.cam01["last_person_confirmed_epoch"]) <= VISION_CAUSAL_HOLD_S
                    )
                    other_key = "bathroom/csi02" if key == "bedroom/csi01" else "bedroom/csi01"
                    other_node = self.csi_nodes.get(other_key)
                    other_mot_recent = (
                        other_node is not None
                        and other_node.last_motion_epoch > 0
                        and (now - other_node.last_motion_epoch) <= ROUTER_APEX_WINDOW_S
                    )
                    if (not is_router_anchored(node.link_topology)) or (
                        not lr_pir_recent and not lr_us_recent and not cam_recent and not other_mot_recent
                    ):
                        node.last_clean_entry_epoch = now
                if node.geometry_tag != prev_tag and node.geometry_tag in (
                    "DIRECT_LOS_CROSSING",
                    "OFF_AXIS_MULTIPATH",
                    "STATIONARY_PRESENCE",
                ):
                    lvl = "alert" if node.geometry_tag == "DIRECT_LOS_CROSSING" else "warn"
                    self._push_event(
                        location.upper(),
                        f"{device_id} {node.geometry_tag.replace('_', ' ')} (z={node.instant_z:.1f}, RSSI {node.rssi_dbm} dBm)",
                        lvl,
                    )

            elif device_id == "sensor01" and channel in ("telemetry", "event"):
                self.sensor01["online"] = True
                self.sensor01["last_seen_epoch"] = now
                pir = bool(payload.get("pir", False))
                self.sensor01["pir"] = pir
                if pir or payload.get("event") == "PIR_MOTION_START":
                    self.sensor01["last_pir_epoch"] = now

                dist = payload.get("distance_cm")
                if dist is not None:
                    d_val = float(dist)
                    self.sensor01["distance_cm"] = round(d_val, 1)
                    self._dist_hist.append(d_val)
                    if len(self._dist_hist) >= 10:
                        self.sensor01["wall_baseline_cm"] = round(_quantile(sorted(self._dist_hist), 0.75), 1)
                    self.sensor01["is_near_zone"] = d_val < (self.sensor01["wall_baseline_cm"] - 35.0)

                if payload.get("light_lux") is not None:
                    self.sensor01["light_lux"] = round(float(payload["light_lux"]), 1)
                if payload.get("sound_level_raw") is not None:
                    self.sensor01["sound_p2p"] = int(payload["sound_level_raw"])
                    if self.sensor01["sound_p2p"] >= 80:
                        self.sensor01["last_acoustic_epoch"] = now
                if payload.get("rssi_dbm") is not None:
                    self.sensor01["rssi_dbm"] = int(payload["rssi_dbm"])

                if channel == "event" and payload.get("event"):
                    ev_name = str(payload["event"])
                    self.sensor01["last_event"] = ev_name
                    if ev_name == "LIGHT_CHANGE":
                        self.sensor01["last_lux_event_epoch"] = now
                    if ev_name in ("PIR_MOTION_START", "SOUND_EVENT", "LIGHT_CHANGE"):
                        self._push_event("LIVINGROOM", f"sensor01 {ev_name}", "info")

            elif device_id == "cam01" and channel == "vision":
                self.cam01["online"] = True
                self.cam01["last_seen_epoch"] = now
                self.cam01["last_vision_epoch"] = now
                self.cam01["person_detected"] = bool(payload.get("person_detected", False))
                self.cam01["person_count"] = int(payload.get("person_count") or 0)
                self.cam01["owner_detected"] = bool(payload.get("owner_detected", False))
                self.cam01["guest_count"] = int(payload.get("guest_count") or 0)
                self.cam01["unverified_person_count"] = int(payload.get("unverified_person_count") or 0)
                self.cam01["person_identities"] = list(payload.get("person_identities") or [])
                self.cam01["max_person_conf"] = payload.get("max_person_conf")
                if self.cam01["person_detected"]:
                    self.cam01["last_person_confirmed_epoch"] = now
                else:
                    self.cam01["last_no_person_epoch"] = now
                dets = payload.get("detections") or []
                person_dets = [d for d in dets if isinstance(d, dict) and d.get("class") == "person"]
                if person_dets:
                    self.cam01["cx"] = person_dets[0].get("cx")
                    self.cam01["cy"] = person_dets[0].get("cy")
                if self.cam01["person_detected"]:
                    id_parts: list[str] = []
                    if self.cam01["owner_detected"]:
                        id_parts.append("YOU")
                    if self.cam01["guest_count"] > 0:
                        id_parts.append(f"{self.cam01['guest_count']} GUEST" + ("S" if self.cam01["guest_count"] > 1 else ""))
                    if self.cam01["unverified_person_count"] > 0 and not id_parts:
                        id_parts.append(f"{self.cam01['unverified_person_count']} UNVERIFIED")
                    id_tag = " + ".join(id_parts) if id_parts else f"person x{self.cam01['person_count']}"
                    self._push_event(
                        "LIVINGROOM",
                        f"cam01 YOLO {id_tag} ({self.cam01['person_count']} total, conf={self.cam01['max_person_conf']})",
                        "good",
                    )

    def snapshot(self) -> dict[str, Any]:
        """Compute current smoothed 2D person estimate and return full JSON state."""
        now = time.time()
        with self._lock:
            self._seq += 1

            # Living room energy (PIR + near-zone ultrasonic + recent YOLO)
            pir_age = now - self.sensor01["last_pir_epoch"] if self.sensor01["last_pir_epoch"] else 999.0
            cam_age = now - self.cam01["last_vision_epoch"] if self.cam01["last_vision_epoch"] else 999.0
            s01_age = now - self.sensor01["last_seen_epoch"] if self.sensor01["last_seen_epoch"] else 999.0

            w_lr = 0.0
            lr_evidence: list[str] = []
            if s01_age < 15.0:
                if self.sensor01["pir"] or pir_age < 3.5:
                    w_lr += 3.2 * math.exp(-max(0.0, pir_age) / 4.0)
                    lr_evidence.append("pir")
                if self.sensor01["is_near_zone"]:
                    w_lr += 2.4
                    lr_evidence.append("ultrasonic")
                if (self.sensor01["sound_p2p"] or 0) >= 80:
                    w_lr += 1.0
                    lr_evidence.append("acoustic")
            if self.cam01["person_detected"] and cam_age < 10.0:
                w_lr += 3.5 * math.exp(-cam_age / 8.0)
                lr_evidence.append("cam_yolo")
            self.sensor01["energy"] = round(w_lr, 2)

            # Anchor coordinates in default normalized floorplan (0..10 x 0..7)
            # Living room anchor shifts closer to sensor01 (3.4, 5.1) when ultrasonic is near
            lr_x = 3.7 if self.sensor01["is_near_zone"] else 5.0
            lr_y = 5.15 if self.sensor01["is_near_zone"] else 4.95

            csi_dicts = {k: v.to_dict(now) for k, v in self.csi_nodes.items()}
            bed = csi_dicts.get("bedroom/csi01")
            bath = csi_dicts.get("bathroom/csi02")

            w_bed = float(bed["energy"]) if bed else 0.0
            w_bath = float(bath["energy"]) if bath else 0.0

            # Bedroom anchor: doorway/Fresnel midpoint on DIRECT_LOS, deeper inside room on multipath/stationary
            if bed and bed["geometry_tag"] == "DIRECT_LOS_CROSSING":
                bed_x, bed_y = 3.25, 3.45
            else:
                bed_x, bed_y = 2.15, 2.05

            if bath and bath["geometry_tag"] == "DIRECT_LOS_CROSSING":
                bath_x, bath_y = 6.75, 3.45
            else:
                bath_x, bath_y = 7.85, 2.05

            active_evidence: list[str] = []
            if lr_evidence:
                active_evidence.append("livingroom:" + "+".join(lr_evidence))
            if bed and bed["geometry_tag"] in ("DIRECT_LOS_CROSSING", "OFF_AXIS_MULTIPATH", "STATIONARY_PRESENCE"):
                active_evidence.append(f"bedroom:{bed['geometry_tag'].lower()}")
            if bath and bath["geometry_tag"] in ("DIRECT_LOS_CROSSING", "OFF_AXIS_MULTIPATH", "STATIONARY_PRESENCE"):
                active_evidence.append(f"bathroom:{bath['geometry_tag'].lower()}")

            # Multimodal Fresnel Disambiguation (router-anchored links only):
            bed_node = self.csi_nodes.get("bedroom/csi01")
            bath_node = self.csi_nodes.get("bathroom/csi02")
            bed_is_router = is_router_anchored(bed_node.link_topology if bed_node else LINK_TOPOLOGY_ROUTER)
            bath_is_router = is_router_anchored(bath_node.link_topology if bath_node else LINK_TOPOLOGY_ROUTER)

            # 1) Shared-Router-Apex: Both Router->Bedroom and Router->Bathroom beams spike together
            #    => person is near the shared Router apex in Living Room / Central Hallway!
            both_beams_active = (
                bed_is_router
                and bath_is_router
                and w_bed >= 1.8
                and w_bath >= 1.8
                and (min(w_bed, w_bath) / max(w_bed, w_bath)) >= 0.45
            )
            # 2) Living Room sensor01/cam01 priority: PIR/ultrasonic/YOLO actively confirms Living Room,
            #    so simultaneous router-anchored CSI ripple is crossing the living-room half of the RF beam.
            lr_confirmed = (w_lr >= 1.5)

            w_bed_eff = w_bed
            w_bath_eff = w_bath
            w_apex = 0.0
            disambiguation = "direct"

            if both_beams_active:
                w_apex = (w_bed + w_bath) * 0.75
                w_bed_eff = w_bed * 0.20
                w_bath_eff = w_bath * 0.20
                disambiguation = "shared_router_apex"
                active_evidence.append("fusion:shared_router_apex")
            elif lr_confirmed and ((bed_is_router and w_bed >= 0.8) or (bath_is_router and w_bath >= 0.8)):
                if bed_is_router:
                    w_bed_eff = w_bed * 0.25
                if bath_is_router:
                    w_bath_eff = w_bath * 0.25
                disambiguation = "livingroom_sensor_priority"
                active_evidence.append("fusion:livingroom_near_beam")

            # Phase 6 Transparent Rule-Based Fusion Parity (identical spec to gold.fused_home_timeline)
            lr_online_f = s01_age <= SENSOR01_FRESH_S
            cam_person_age = (
                now - self.cam01["last_person_confirmed_epoch"]
                if self.cam01["last_person_confirmed_epoch"]
                else 999.0
            )
            cam_no_person_age = (
                now - self.cam01["last_no_person_epoch"]
                if self.cam01["last_no_person_epoch"]
                else 999.0
            )
            cam_online_f = bool(self.cam01["online"]) or cam_age <= 10.0
            cam_confirmed_f = cam_person_age <= VISION_CAUSAL_HOLD_S
            cam_neg_f = (not cam_confirmed_f) and (cam_no_person_age <= VISION_CAUSAL_HOLD_S)

            bed_age = (now - bed_node.last_seen_epoch) if (bed_node and bed_node.last_seen_epoch > 0) else 999.0
            bath_age = (now - bath_node.last_seen_epoch) if (bath_node and bath_node.last_seen_epoch > 0) else 999.0
            bed_online_f = bool(bed_node and bed_node.baseline_ready and bed_node.csi_frames > 0 and bed_age <= CSI_FRESH_S)
            bath_online_f = bool(bath_node and bath_node.baseline_ready and bath_node.csi_frames > 0 and bath_age <= CSI_FRESH_S)

            bed_mot_age = (now - bed_node.last_motion_epoch) if (bed_node and bed_node.last_motion_epoch > 0) else 999.0
            bath_mot_age = (now - bath_node.last_motion_epoch) if (bath_node and bath_node.last_motion_epoch > 0) else 999.0
            bed_entry_age = (now - bed_node.last_clean_entry_epoch) if (bed_node and bed_node.last_clean_entry_epoch > 0) else 999.0
            bath_entry_age = (now - bath_node.last_clean_entry_epoch) if (bath_node and bath_node.last_clean_entry_epoch > 0) else 999.0

            ac_age = (now - self.sensor01["last_acoustic_epoch"]) if self.sensor01["last_acoustic_epoch"] else 999.0
            lux_ev_age = (now - self.sensor01["last_lux_event_epoch"]) if self.sensor01["last_lux_event_epoch"] else 999.0

            fusion_decision = evaluate_fusion_snapshot(
                FusionInputs(
                    lr_online=lr_online_f,
                    cam_online=cam_online_f,
                    bed_online=bed_online_f,
                    bath_online=bath_online_f,
                    lr_pir=lr_online_f and (bool(self.sensor01["pir"]) or pir_age <= PIR_CAUSAL_HOLD_S),
                    lr_ultrasonic_near=lr_online_f and bool(self.sensor01["is_near_zone"]),
                    lr_acoustic_real=lr_online_f and (ac_age <= 1.0 or (self.sensor01["sound_p2p"] or 0) >= 80),
                    lr_lux_change=lr_online_f and lux_ev_age <= 1.0,
                    lr_light_lux=self.sensor01["light_lux"] if lr_online_f else None,
                    cam_person_confirmed=cam_confirmed_f,
                    cam_checked_no_person=cam_neg_f,
                    cam_person_count=int(self.cam01["person_count"] or 0) if cam_confirmed_f else 0,
                    bed_topology=bed_node.link_topology if bed_node else LINK_TOPOLOGY_ROUTER,
                    bed_motion=bed_online_f and bool(bed_node and bed_node.is_motion),
                    bed_motion_recent_1s=bed_online_f and bed_mot_age <= ROUTER_APEX_WINDOW_S,
                    bed_direct_los=bed_online_f and bool(bed_node and bed_node.geometry_tag == "DIRECT_LOS_CROSSING"),
                    bed_stationary=bed_online_f and bool(bed_node and bed_node.is_stationary),
                    bed_clean_entry_30s=1.0 <= bed_entry_age <= CSI_STATIONARY_HOLD_WINDOW_S,
                    bath_topology=bath_node.link_topology if bath_node else LINK_TOPOLOGY_ROUTER,
                    bath_motion=bath_online_f and bool(bath_node and bath_node.is_motion),
                    bath_motion_recent_1s=bath_online_f and bath_mot_age <= ROUTER_APEX_WINDOW_S,
                    bath_direct_los=bath_online_f and bool(bath_node and bath_node.geometry_tag == "DIRECT_LOS_CROSSING"),
                    bath_stationary=bath_online_f and bool(bath_node and bath_node.is_stationary),
                    bath_clean_entry_30s=1.0 <= bath_entry_age <= CSI_STATIONARY_HOLD_WINDOW_S,
                )
            )

            total_w = w_lr + w_apex + w_bed_eff + w_bath_eff
            active_room = "quiet"
            if total_w >= 0.65:
                apex_x, apex_y = 5.0, 4.75
                tx = (w_lr * lr_x + w_apex * apex_x + w_bed_eff * bed_x + w_bath_eff * bath_x) / total_w
                ty = (w_lr * lr_y + w_apex * apex_y + w_bed_eff * bed_y + w_bath_eff * bath_y) / total_w

                if not self.has_fix:
                    self.pos_x, self.pos_y = tx, ty
                    self.has_fix = True
                else:
                    # Smooth glide across rooms (~0.38 responsiveness at 4 Hz)
                    self.pos_x = self.pos_x * 0.62 + tx * 0.38
                    self.pos_y = self.pos_y * 0.62 + ty * 0.38

                # Pick honest dominant room label using disambiguated weights
                weights = [
                    ("livingroom", w_lr + w_apex),
                    ("bedroom", w_bed_eff),
                    ("bathroom", w_bath_eff),
                ]
                dom_room, _dom_w = max(weights, key=lambda kv: kv[1])
                active_room = dom_room

                if fusion_decision.decision_rule == "R1_MULTI_ROOM_LOCAL_CONCURRENT":
                    zone_label = "MULTI-ROOM (Living Room + Bedroom/Bath Peer Link)"
                    unc = 0.85
                elif dom_room == "livingroom" and both_beams_active and not lr_confirmed:
                    zone_label = "LIVING ROOM / HALL (Shared Router Apex)"
                    unc = 0.95
                elif dom_room == "livingroom" and lr_confirmed and ((bed_is_router and w_bed >= 1.5) or (bath_is_router and w_bath >= 1.5)):
                    zone_label = "LIVING ROOM (Crossing Near RF Beam)"
                    unc = 0.80
                elif dom_room == "livingroom":
                    zone_label = "LIVING ROOM (Near Sensor)" if self.sensor01["is_near_zone"] else "LIVING ROOM"
                    unc = 0.65 if self.sensor01["is_near_zone"] else 1.05
                elif dom_room == "bedroom" and bed and bed["geometry_tag"] == "DIRECT_LOS_CROSSING":
                    zone_label = (
                        "BEDROOM ↔ BATHROOM (Peer Local LOS)"
                        if not bed_is_router
                        else "BEDROOM DOORWAY (Direct LOS)"
                    )
                    unc = 0.72
                elif dom_room == "bathroom" and bath and bath["geometry_tag"] == "DIRECT_LOS_CROSSING":
                    zone_label = "BATHROOM DOORWAY (Direct LOS)"
                    unc = 0.72
                elif dom_room == "bedroom":
                    zone_label = "BEDROOM / BATHROOM (Peer Local)" if not bed_is_router else "BEDROOM"
                    unc = 1.15 if (bed and bed["geometry_tag"] == "OFF_AXIS_MULTIPATH") else 1.35
                else:
                    zone_label = "BATHROOM"
                    unc = 1.15 if (bath and bath["geometry_tag"] == "OFF_AXIS_MULTIPATH") else 1.35

                self.estimated_zone = zone_label
                self.uncertainty_r = round(unc, 2)
                self.trail.append(
                    {
                        "x": round(self.pos_x, 3),
                        "y": round(self.pos_y, 3),
                        "t": round(now, 2),
                        "zone": zone_label,
                        "w": round(min(10.0, total_w), 2),
                    }
                )
            else:
                self.estimated_zone = "QUIET (No Active Motion)"
                self.uncertainty_r = 1.65
                active_room = "quiet"

            if self.estimated_zone != self.prev_zone and not self.estimated_zone.startswith("QUIET"):
                prev_clean = self.prev_zone.split(" (")[0]
                next_clean = self.estimated_zone.split(" (")[0]
                if prev_clean != next_clean:
                    self._push_event("MOVE", f"{prev_clean} → {next_clean}", "move")
            self.prev_zone = self.estimated_zone

            # Recent 60 s compact series for sparklines
            series = {
                k: list(node.history)[-160:]
                for k, node in self.csi_nodes.items()
            }

            return {
                "seq": self._seq,
                "ts_local": datetime.datetime.now().astimezone().strftime("%H:%M:%S"),
                "ts_epoch": round(now, 2),
                "tracker": {
                    "x": round(self.pos_x, 3),
                    "y": round(self.pos_y, 3),
                    "has_fix": self.has_fix,
                    "active": total_w >= 0.65,
                    "active_room": active_room,
                    "disambiguation": disambiguation,
                    "total_weight": round(total_w, 2),
                    "weights": {
                        "livingroom": round(w_lr + w_apex, 2),
                        "bedroom": round(w_bed_eff, 2),
                        "bathroom": round(w_bath_eff, 2),
                        "raw_bedroom": round(w_bed, 2),
                        "raw_bathroom": round(w_bath, 2),
                    },
                    "zone": self.estimated_zone,
                    "uncertainty_r": self.uncertainty_r,
                    "evidence": active_evidence,
                    "fusion": fusion_decision.to_dict(),
                },
                "sensor01": {
                    "online": self.sensor01["online"],
                    "ip": self.sensor01["ip"],
                    "pir": self.sensor01["pir"],
                    "distance_cm": self.sensor01["distance_cm"],
                    "wall_baseline_cm": self.sensor01["wall_baseline_cm"],
                    "is_near_zone": self.sensor01["is_near_zone"],
                    "light_lux": self.sensor01["light_lux"],
                    "sound_p2p": self.sensor01["sound_p2p"],
                    "rssi_dbm": self.sensor01["rssi_dbm"],
                    "energy": self.sensor01["energy"],
                },
                "cam01": {
                    "online": self.cam01["online"],
                    "ip": self.cam01["ip"],
                    "person_detected": self.cam01["person_detected"],
                    "person_count": self.cam01["person_count"],
                    "owner_detected": self.cam01["owner_detected"],
                    "guest_count": self.cam01["guest_count"],
                    "unverified_person_count": self.cam01["unverified_person_count"],
                    "person_identities": self.cam01["person_identities"],
                    "max_person_conf": self.cam01["max_person_conf"],
                },
                "csi": csi_dicts,
                "trail": list(self.trail),
                "events": list(self.events)[:20],
                "series": series,
            }


class Broadcaster:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._clients: list[queue.Queue[str]] = []

    def subscribe(self) -> queue.Queue[str]:
        q: queue.Queue[str] = queue.Queue(maxsize=32)
        with self._lock:
            self._clients.append(q)
        return q

    def unsubscribe(self, q: queue.Queue[str]) -> None:
        with self._lock:
            if q in self._clients:
                self._clients.remove(q)

    def publish(self, line: str) -> None:
        with self._lock:
            dead: list[queue.Queue[str]] = []
            for q in self._clients:
                try:
                    q.put_nowait(line)
                except queue.Full:
                    # Drop oldest frame rather than disconnecting slow browser tab
                    try:
                        q.get_nowait()
                        q.put_nowait(line)
                    except queue.Empty:
                        dead.append(q)
            for q in dead:
                self._clients.remove(q)


class ThreadedHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def make_handler(html_path: pathlib.Path, tracker: RealtimeRoomTracker, broadcaster: Broadcaster):
    class RoomMapHandler(http.server.BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def do_GET(self) -> None:
            if self.path in ("/", "/index.html"):
                body = html_path.read_bytes()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if self.path == "/api/state":
                body = json.dumps(tracker.snapshot(), separators=(",", ":")).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if self.path == "/stream":
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("Connection", "keep-alive")
                self.end_headers()

                q = broadcaster.subscribe()
                try:
                    # Send immediate initial state on connect
                    init_line = json.dumps(tracker.snapshot(), separators=(",", ":"))
                    self.wfile.write(f"data: {init_line}\n\n".encode("utf-8"))
                    self.wfile.flush()
                    while True:
                        try:
                            data = q.get(timeout=15)
                            self.wfile.write(f"data: {data}\n\n".encode("utf-8"))
                            self.wfile.flush()
                        except queue.Empty:
                            self.wfile.write(b": keepalive\n\n")
                            self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError):
                    pass
                finally:
                    broadcaster.unsubscribe(q)
                return

            self.send_error(404, "Not Found")

        def do_POST(self) -> None:
            if self.path == "/api/recalibrate":
                tracker.recalibrate()
                body = b'{"ok":true}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if self.path == "/api/clear-trail":
                tracker.clear_trail()
                body = b'{"ok":true}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            self.send_error(404, "Not Found")

    return RoomMapHandler


def main() -> None:
    parser = argparse.ArgumentParser(description="TillYes Real-Time Multi-Room Movement & Fresnel CSI Server")
    parser.add_argument("--broker", default="192.168.0.24", help="Local Mosquitto IP (default: 192.168.0.24)")
    parser.add_argument("--mqtt-port", type=int, default=1883, help="Mosquitto port (default: 1883)")
    parser.add_argument("--host", default="127.0.0.1", help="HTTP bind address (default: 127.0.0.1)")
    parser.add_argument("--http-port", type=int, default=8769, help="HTTP port (default: 8769)")
    parser.add_argument("--hz", type=float, default=4.0, help="SSE broadcast rate in Hz (default: 4.0)")
    parser.add_argument("--html", type=pathlib.Path, default=DEFAULT_HTML_PATH, help="HTML UI file")
    args = parser.parse_args()

    if not args.html.exists():
        sys.exit(f"HTML file not found: {args.html}")

    tracker = RealtimeRoomTracker()
    broadcaster = Broadcaster()
    stop_ev = threading.Event()

    def _sig(_s: int, _f: Any) -> None:
        stop_ev.set()

    signal.signal(signal.SIGINT, _sig)
    signal.signal(signal.SIGTERM, _sig)

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="tillyes-realtime-room-map")

    def on_connect(cli: mqtt.Client, _ud: Any, _fl: Any, rc: Any, _props: Any = None) -> None:
        print(f"[ROOM-MAP] Connected to MQTT {args.broker}:{args.mqtt_port} (rc={rc}); subscribing home/#", flush=True)
        cli.subscribe("home/#", qos=0)

    def on_message(_cli: mqtt.Client, _ud: Any, msg: mqtt.MQTTMessage) -> None:
        try:
            payload = json.loads(msg.payload.decode("utf-8", errors="replace"))
        except json.JSONDecodeError:
            return
        if isinstance(payload, dict):
            tracker.handle_mqtt(msg.topic, payload)

    client.on_connect = on_connect
    client.on_message = on_message
    client.reconnect_delay_set(min_delay=1, max_delay=10)
    client.connect(args.broker, args.mqtt_port, keepalive=30)
    client.loop_start()

    def broadcast_loop() -> None:
        period = 1.0 / max(1.0, args.hz)
        while not stop_ev.is_set():
            snap = tracker.snapshot()
            broadcaster.publish(json.dumps(snap, separators=(",", ":")))
            stop_ev.wait(period)

    t_bcast = threading.Thread(target=broadcast_loop, daemon=True)
    t_bcast.start()

    server = ThreadedHTTPServer((args.host, args.http_port), make_handler(args.html, tracker, broadcaster))
    print(f"[ROOM-MAP] Real-Time Multi-Room Movement Dashboard at http://{args.host}:{args.http_port}/", flush=True)

    srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
    srv_thread.start()

    try:
        while not stop_ev.is_set():
            stop_ev.wait(0.5)
    finally:
        print("[ROOM-MAP] Shutting down...", flush=True)
        stop_ev.set()
        server.shutdown()
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    main()
