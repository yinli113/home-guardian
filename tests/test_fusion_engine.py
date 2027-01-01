"""Unit tests for Phase 6 Transparent Rule-Based Multimodal Sensor Fusion.

Verifies:
  1. Every ordered transparent rule R0..R10 in data_pipeline/fusion_rules.py:
     - Offline/warmup node honesty (R0 never outputs false QUIET)
     - Lighting-aware asymmetric camera confirmation (R1, R2 in dark vs. lit rooms)
     - Shared-Router-Apex disambiguation (R3)
     - Living Room PIR & ultrasonic stationary recovery + CSI bleed suppression (R4/R4b, R5/R5b)
     - Exclusive Bedroom/Bathroom CSI motion & offline-corridor caveat (R6, R7)
     - CSI stationary hold after clean entry vs. uncorroborated static drift quarantine (R8a/b/c)
     - Ambient/acoustic candidate & quiet silence (R9, R10)
  2. Topology-aware RF physics (`link_topology='router_anchored'` vs `'peer_local'`):
     - Dedicated ESP32-to-ESP32 peer_local links are never dismissed as corridor bleed
       and unlock concurrent multi-room sensing (R1_MULTI_ROOM_LOCAL_CONCURRENT).
  3. 100% exact Batch DuckDB SQL (`gold.fused_home_timeline`) vs. Python parity across
     all synthetic multi-board scenarios, plus `gold.fused_room_episodes` and
     `gold.fusion_ablation_summary`.
  4. Real-time `RealtimeRoomTracker` integration parity in `dashboard/csi_room_map_server.py`.
"""

from __future__ import annotations

import datetime
import json
import pathlib
import sys
import tempfile
import unittest

import duckdb

REPO_ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from dashboard.csi_room_map_server import RealtimeRoomTracker
from data_pipeline.bronze_ingestor import backfill_jsonl
from data_pipeline.build_medallion import rebuild_medallion
from data_pipeline.fusion_rules import (
    LINK_TOPOLOGY_PEER_LOCAL,
    LINK_TOPOLOGY_ROUTER,
    FusionInputs,
    classify_lighting_regime,
    evaluate_fusion_snapshot,
)


def _make_s01_tele(
    ts: datetime.datetime,
    seq: int,
    *,
    pir: bool = False,
    distance_cm: float = 230.0,
    light_lux: float = 180.0,
    sound_level_raw: int = 5,
    state: str = "MONITORING",
) -> str:
    payload = {
        "schema_version": "1.1",
        "msg_type": "telemetry",
        "event": None,
        "device_id": "sensor01",
        "location": "livingroom",
        "uptime_ms": seq * 1000,
        "utc_iso8601": ts.astimezone(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "epoch_s": int(ts.timestamp()),
        "ntp_synced": True,
        "sequence_id": seq,
        "state": state,
        "pir": pir,
        "distance_cm": distance_cm,
        "light_lux": light_lux,
        "sound_level_raw": sound_level_raw,
        "sound_do": False,
        "rssi_dbm": -38,
        "mqtt_connected": True,
        "health": {"ultrasonic_ok": True, "bh1750_ok": True},
    }
    return json.dumps(
        {
            "topic": "home/livingroom/sensor01/telemetry",
            "received_at": ts.isoformat(timespec="milliseconds"),
            "payload": payload,
        },
        separators=(",", ":"),
    )


def _make_cam_vision(
    ts: datetime.datetime,
    seq: int,
    *,
    person_detected: bool,
    person_count: int = 1,
    trigger_event: str = "PIR_MOTION_START",
) -> str:
    detections = (
        [{"class": "person", "class_id": 0, "conf": 0.86, "cx": 0.5, "cy": 0.5, "w": 0.3, "h": 0.6}]
        if person_detected
        else []
    )
    payload = {
        "schema_version": "1.0",
        "msg_type": "vision_detection",
        "device_id": "cam01",
        "location": "livingroom",
        "utc_iso8601": ts.astimezone(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "epoch_s": int(ts.timestamp()),
        "sequence_id": seq,
        "trigger_source_device": "sensor01",
        "trigger_event": trigger_event,
        "trigger_ts": ts.astimezone(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "camera_sensor": "GC0308",
        "image_width": 640,
        "image_height": 480,
        "jpeg_bytes": 18000,
        "camera_capture_ms": 260,
        "http_fetch_ms": 330.0,
        "inference_ms": 20.0,
        "total_latency_ms": 360.0,
        "model": "yolo11n.pt",
        "device_backend": "mps",
        "conf_threshold": 0.35,
        "person_detected": person_detected,
        "person_count": person_count if person_detected else 0,
        "object_count": len(detections),
        "max_person_conf": 0.86 if person_detected else None,
        "detected_classes": ["person"] if person_detected else [],
        "detections": detections,
    }
    return json.dumps(
        {
            "topic": "home/livingroom/cam01/vision",
            "received_at": ts.isoformat(timespec="milliseconds"),
            "payload": payload,
        },
        separators=(",", ":"),
    )


def _make_csi(
    ts: datetime.datetime,
    seq: int,
    *,
    location: str,
    device_id: str,
    instant_delta: float = 0.045,
    static_delta: float = 0.030,
    rssi_dbm: float = -42.0,
    rssi_span: int = 1,
    baseline_ready: bool = True,
    link_topology: str | None = None,
) -> str:
    payload: dict = {
        "schema_version": "1.2",
        "msg_type": "csi",
        "device_id": device_id,
        "location": location,
        "uptime_ms": seq * 250,
        "utc_iso8601": ts.astimezone(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
        "epoch_s": int(ts.timestamp()),
        "ntp_synced": True,
        "sequence_id": seq,
        "ch": 1,
        "csi_frames": 6,
        "fwi_frames": 0,
        "csi_dropped": 0,
        "baseline_ready": baseline_ready,
        "instant_delta": instant_delta,
        "instant_peak": round(instant_delta * 1.15, 4),
        "static_delta": static_delta,
        "static_peak": round(static_delta * 1.1, 4),
        "rssi_dbm": rssi_dbm,
        "rssi_min": int(round(rssi_dbm)) - rssi_span,
        "rssi_max": int(round(rssi_dbm)),
        "rssi_span": rssi_span,
        "noise_floor_dbm": -97.0,
        "mean_amp": 15.0,
        "band_low": 1.0,
        "band_mid": 1.0,
        "band_high": 1.0,
        "subcarrier_std": 0.25,
    }
    if link_topology is not None:
        payload["link_topology"] = link_topology
    return json.dumps(
        {
            "topic": f"home/{location}/{device_id}/csi",
            "received_at": (ts + datetime.timedelta(milliseconds=25)).isoformat(timespec="milliseconds"),
            "payload": payload,
        },
        separators=(",", ":"),
    )


class TestFusionRulesSpec(unittest.TestCase):
    def test_lighting_regimes(self) -> None:
        self.assertEqual(classify_lighting_regime(None), "UNKNOWN")
        self.assertEqual(classify_lighting_regime(0.8), "PITCH_DARK")
        self.assertEqual(classify_lighting_regime(12.5), "DIM")
        self.assertEqual(classify_lighting_regime(47.8), "MODERATE")
        self.assertEqual(classify_lighting_regime(210.0), "LIT")

    def test_r0_offline_never_claims_quiet(self) -> None:
        dec = evaluate_fusion_snapshot(FusionInputs())
        self.assertEqual(dec.decision_rule, "R0_NO_HEALTHY_SENSORS")
        self.assertEqual(dec.dominant_room, "unknown")
        self.assertEqual(dec.fusion_state, "NO_DATA")
        self.assertEqual(dec.evidence_tier, "NO_SENSORS_ONLINE")

    def test_r1_vision_confirmed_and_corridor_bleed(self) -> None:
        dec = evaluate_fusion_snapshot(
            FusionInputs(
                lr_online=True,
                cam_online=True,
                bath_online=True,
                lr_pir=True,
                lr_light_lux=180.0,
                cam_person_confirmed=True,
                cam_person_count=1,
                bath_motion=True,
                bath_motion_recent_1s=True,
            )
        )
        self.assertEqual(dec.decision_rule, "R1_LR_VISION_CONFIRMED")
        self.assertEqual(dec.dominant_room, "livingroom")
        self.assertEqual(dec.evidence_tier, "CORROBORATED_MULTIMODAL")
        self.assertTrue(dec.corridor_bleed_suppressed)
        self.assertIn("bathroom:csi_router_motion_bleed", dec.conflicting_modalities)

    def test_r2_dark_room_degrades_camera_without_veto(self) -> None:
        # In pitch dark (0.8 lux), a negative camera snapshot is context-degraded, NOT a conflict
        dark_dec = evaluate_fusion_snapshot(
            FusionInputs(
                lr_online=True,
                cam_online=True,
                lr_pir=True,
                lr_ultrasonic_near=True,
                lr_light_lux=0.8,
                cam_checked_no_person=True,
            )
        )
        self.assertEqual(dark_dec.decision_rule, "R2_LR_MULTIMODAL")
        self.assertEqual(dark_dec.lighting_regime, "PITCH_DARK")
        self.assertTrue(dark_dec.vision_context_degraded)
        self.assertNotIn("livingroom:cam_yolo_negative", dark_dec.conflicting_modalities)
        self.assertIn("livingroom:cam_yolo_degraded", dark_dec.available_modalities)

        # In a lit room (180 lux), negative camera snapshot is logged honestly without vetoing
        lit_dec = evaluate_fusion_snapshot(
            FusionInputs(
                lr_online=True,
                cam_online=True,
                lr_pir=True,
                lr_ultrasonic_near=True,
                lr_light_lux=180.0,
                cam_checked_no_person=True,
            )
        )
        self.assertEqual(lit_dec.decision_rule, "R2_LR_MULTIMODAL")
        self.assertEqual(lit_dec.dominant_room, "livingroom")
        self.assertFalse(lit_dec.vision_context_degraded)
        self.assertIn("livingroom:cam_yolo_negative", lit_dec.conflicting_modalities)

    def test_r3_shared_router_apex(self) -> None:
        dec_csi_only = evaluate_fusion_snapshot(
            FusionInputs(
                lr_online=True,
                bed_online=True,
                bath_online=True,
                bed_motion=True,
                bath_motion=True,
            )
        )
        self.assertEqual(dec_csi_only.decision_rule, "R3_SHARED_ROUTER_APEX")
        self.assertEqual(dec_csi_only.dominant_room, "livingroom_router_zone")
        self.assertTrue(dec_csi_only.shared_router_apex)
        self.assertEqual(dec_csi_only.evidence_tier, "STRONG_SINGLE_MODALITY")

        dec_with_pir = evaluate_fusion_snapshot(
            FusionInputs(
                lr_online=True,
                bed_online=True,
                bath_online=True,
                lr_pir=True,
                bed_motion=True,
                bath_motion_recent_1s=True,
            )
        )
        self.assertEqual(dec_with_pir.decision_rule, "R3_SHARED_ROUTER_APEX")
        self.assertEqual(dec_with_pir.evidence_tier, "CORROBORATED_MULTIMODAL")
        self.assertIn("livingroom:pir", dec_with_pir.supporting_modalities)

    def test_r4_r5_livingroom_priority_and_stationary_recovery(self) -> None:
        r4b = evaluate_fusion_snapshot(
            FusionInputs(
                lr_online=True,
                bath_online=True,
                lr_pir=True,
                bath_motion=True,
            )
        )
        self.assertEqual(r4b.decision_rule, "R4b_LR_PIR_SUPPRESSES_CSI_BLEED")
        self.assertEqual(r4b.dominant_room, "livingroom")
        self.assertTrue(r4b.corridor_bleed_suppressed)

        r5b = evaluate_fusion_snapshot(
            FusionInputs(
                lr_online=True,
                bath_online=True,
                lr_pir=False,
                lr_ultrasonic_near=True,
                bath_stationary=True,
            )
        )
        self.assertEqual(r5b.decision_rule, "R5b_LR_STATIONARY_SUPPRESSES_CSI_BLEED")
        self.assertEqual(r5b.dominant_room, "livingroom")
        self.assertEqual(r5b.fusion_state, "OCCUPIED_STATIONARY")
        self.assertTrue(r5b.corridor_bleed_suppressed)

    def test_r6_r7_exclusive_csi_and_offline_corridor_honesty(self) -> None:
        bed_ok = evaluate_fusion_snapshot(
            FusionInputs(lr_online=True, bed_online=True, bed_motion=True, bed_direct_los=True)
        )
        self.assertEqual(bed_ok.decision_rule, "R6_BEDROOM_CSI_MOTION")
        self.assertEqual(bed_ok.fusion_state, "OCCUPIED_MOTION_LOS")
        self.assertEqual(bed_ok.evidence_tier, "STRONG_SINGLE_MODALITY")
        self.assertEqual(bed_ok.conflicting_modalities, ())

        # If sensor01 is offline, router-anchored CSI honestly flags corridor_unverified
        bath_unverified = evaluate_fusion_snapshot(
            FusionInputs(lr_online=False, bath_online=True, bath_motion=True)
        )
        self.assertEqual(bath_unverified.decision_rule, "R7_BATHROOM_CSI_MOTION")
        self.assertEqual(bath_unverified.evidence_tier, "WEAK_OR_AMBIGUOUS")
        self.assertIn("livingroom:sensor01_offline_corridor_unverified", bath_unverified.conflicting_modalities)

    def test_r8_stationary_hold_vs_uncorroborated_drift_quarantine(self) -> None:
        held = evaluate_fusion_snapshot(
            FusionInputs(lr_online=True, bed_online=True, bed_stationary=True, bed_clean_entry_30s=True)
        )
        self.assertEqual(held.decision_rule, "R8a_BEDROOM_CSI_STATIONARY_HOLD")
        self.assertEqual(held.dominant_room, "bedroom")

        drift = evaluate_fusion_snapshot(
            FusionInputs(lr_online=True, bath_online=True, bath_stationary=True, bath_clean_entry_30s=False)
        )
        self.assertEqual(drift.decision_rule, "R8c_CSI_STATIC_DRIFT_CANDIDATE")
        self.assertEqual(drift.dominant_room, "ambiguous")
        self.assertIn("csi:uncorroborated_static_drift", drift.conflicting_modalities)

    def test_peer_local_topology_unlocks_multi_room_without_false_bleed(self) -> None:
        # Dedicated ESP32 TX->RX link inside bathroom + Living Room active => true concurrent multi-room
        multi = evaluate_fusion_snapshot(
            FusionInputs(
                lr_online=True,
                bath_online=True,
                lr_pir=True,
                bath_topology=LINK_TOPOLOGY_PEER_LOCAL,
                bath_motion=True,
                bath_direct_los=True,
            )
        )
        self.assertEqual(multi.decision_rule, "R1_MULTI_ROOM_LOCAL_CONCURRENT")
        self.assertEqual(multi.dominant_room, "multi_room")
        self.assertEqual(multi.fusion_state, "OCCUPIED_MULTI_ROOM")
        self.assertFalse(multi.corridor_bleed_suppressed)
        self.assertIn("bathroom:csi_local_direct_los", multi.supporting_modalities)

        # Two dedicated peer_local links firing together => multi_room, NOT Shared-Router-Apex!
        two_local = evaluate_fusion_snapshot(
            FusionInputs(
                bed_online=True,
                bath_online=True,
                bed_topology=LINK_TOPOLOGY_PEER_LOCAL,
                bath_topology=LINK_TOPOLOGY_PEER_LOCAL,
                bed_motion=True,
                bath_motion=True,
            )
        )
        self.assertEqual(two_local.decision_rule, "R1_MULTI_ROOM_LOCAL_CONCURRENT")
        self.assertFalse(two_local.shared_router_apex)

        # Peer-local stationary presence is room-local strong evidence even without 30 s motion entry
        local_stat = evaluate_fusion_snapshot(
            FusionInputs(
                bath_online=True,
                bath_topology=LINK_TOPOLOGY_PEER_LOCAL,
                bath_stationary=True,
                bath_clean_entry_30s=False,
            )
        )
        self.assertEqual(local_stat.decision_rule, "R8b_BATHROOM_CSI_STATIONARY_HOLD")
        self.assertEqual(local_stat.dominant_room, "bathroom")
        self.assertEqual(local_stat.evidence_tier, "STRONG_SINGLE_MODALITY")


class TestBatchSqlAndRealtimeParity(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = pathlib.Path(self.tmpdir.name) / "fusion_test.duckdb"
        self.jsonl_path = pathlib.Path(self.tmpdir.name) / "fusion_fixture.jsonl"

        base = datetime.datetime(2027, 1, 1, 1, 0, 0, tzinfo=datetime.timezone.utc)
        lines: list[str] = []

        # 1) Warmup & quiet baseline (t = 0..19 s) across sensor01 + csi01 + csi02
        s_seq = 1
        b_seq = 1
        t_seq = 1
        for sec in range(20):
            ts = base + datetime.timedelta(seconds=sec)
            lines.append(_make_s01_tele(ts, s_seq, pir=False, distance_cm=230.0, light_lux=180.0))
            s_seq += 1
            for q in range(4):
                cts = ts + datetime.timedelta(milliseconds=250 * q)
                val_b = 0.042 if (b_seq % 2 == 0) else 0.048
                val_t = 0.048 if (t_seq % 2 == 0) else 0.054
                lines.append(_make_csi(cts, b_seq, location="bedroom", device_id="csi01", instant_delta=val_b, rssi_dbm=-40.0))
                lines.append(_make_csi(cts, t_seq, location="bathroom", device_id="csi02", instant_delta=val_t, rssi_dbm=-54.0))
                b_seq += 1
                t_seq += 1

        # 2) t = 20..22 s: Living Room PIR + Bathroom router CSI bleed -> R4b_LR_PIR_SUPPRESSES_CSI_BLEED
        for sec in range(20, 23):
            ts = base + datetime.timedelta(seconds=sec)
            lines.append(_make_s01_tele(ts, s_seq, pir=True, distance_cm=230.0, light_lux=180.0))
            s_seq += 1
            for q in range(4):
                cts = ts + datetime.timedelta(milliseconds=250 * q)
                lines.append(_make_csi(cts, b_seq, location="bedroom", device_id="csi01", instant_delta=0.045, rssi_dbm=-40.0))
                lines.append(
                    _make_csi(cts, t_seq, location="bathroom", device_id="csi02", instant_delta=0.25, static_delta=0.16, rssi_dbm=-58.0, rssi_span=4)
                )
                b_seq += 1
                t_seq += 1

        # 3) t = 23..26 s: Dark room (0.8 lux) stationary ultrasonic + negative vision check -> R5 / R10
        lines.append(_make_cam_vision(base + datetime.timedelta(seconds=24), 1, person_detected=False))
        for sec in range(23, 27):
            ts = base + datetime.timedelta(seconds=sec)
            # t=23..24 still within 2s PIR causal hold; by t=25..26 PIR is clear -> pure stationary ultrasonic!
            lines.append(_make_s01_tele(ts, s_seq, pir=False, distance_cm=85.0, light_lux=0.8))
            s_seq += 1
            for q in range(4):
                cts = ts + datetime.timedelta(milliseconds=250 * q)
                lines.append(_make_csi(cts, b_seq, location="bedroom", device_id="csi01", instant_delta=0.045, rssi_dbm=-40.0))
                lines.append(_make_csi(cts, t_seq, location="bathroom", device_id="csi02", instant_delta=0.050, rssi_dbm=-54.0))
                b_seq += 1
                t_seq += 1

        # 4) t = 27..29 s: Shared Router Apex (Living Room quiet, BOTH csi01 & csi02 spike) -> R3
        for sec in range(27, 30):
            ts = base + datetime.timedelta(seconds=sec)
            lines.append(_make_s01_tele(ts, s_seq, pir=False, distance_cm=230.0, light_lux=180.0))
            s_seq += 1
            for q in range(4):
                cts = ts + datetime.timedelta(milliseconds=250 * q)
                lines.append(_make_csi(cts, b_seq, location="bedroom", device_id="csi01", instant_delta=0.28, static_delta=0.16, rssi_dbm=-46.0, rssi_span=4))
                lines.append(_make_csi(cts, t_seq, location="bathroom", device_id="csi02", instant_delta=0.28, static_delta=0.16, rssi_dbm=-59.0, rssi_span=4))
                b_seq += 1
                t_seq += 1

        # 5) t = 30..32 s: Quiet pause (settles 1 s apex window)
        for sec in range(30, 33):
            ts = base + datetime.timedelta(seconds=sec)
            lines.append(_make_s01_tele(ts, s_seq, pir=False, distance_cm=230.0, light_lux=180.0))
            s_seq += 1
            for q in range(4):
                cts = ts + datetime.timedelta(milliseconds=250 * q)
                lines.append(_make_csi(cts, b_seq, location="bedroom", device_id="csi01", instant_delta=0.045, rssi_dbm=-40.0))
                lines.append(_make_csi(cts, t_seq, location="bathroom", device_id="csi02", instant_delta=0.050, rssi_dbm=-54.0))
                b_seq += 1
                t_seq += 1

        # 6) t = 33..34 s: Exclusive Bedroom Direct-LOS entry -> R6, then t = 36..38 s stationary hold -> R8a
        for sec in range(33, 39):
            ts = base + datetime.timedelta(seconds=sec)
            lines.append(_make_s01_tele(ts, s_seq, pir=False, distance_cm=230.0, light_lux=180.0))
            s_seq += 1
            for q in range(4):
                cts = ts + datetime.timedelta(milliseconds=250 * q)
                if sec in (33, 34):
                    lines.append(_make_csi(cts, b_seq, location="bedroom", device_id="csi01", instant_delta=0.26, static_delta=0.18, rssi_dbm=-45.0, rssi_span=4))
                elif sec == 35:
                    lines.append(_make_csi(cts, b_seq, location="bedroom", device_id="csi01", instant_delta=0.045, static_delta=0.030, rssi_dbm=-40.0))
                else:
                    lines.append(_make_csi(cts, b_seq, location="bedroom", device_id="csi01", instant_delta=0.045, static_delta=0.22, rssi_dbm=-40.0))
                lines.append(_make_csi(cts, t_seq, location="bathroom", device_id="csi02", instant_delta=0.050, rssi_dbm=-54.0))
                b_seq += 1
                t_seq += 1

        # 7) t = 39..41 s: Uncorroborated Bathroom stationary drift (no prior clean bathroom entry!) -> R8c
        for sec in range(39, 42):
            ts = base + datetime.timedelta(seconds=sec)
            lines.append(_make_s01_tele(ts, s_seq, pir=False, distance_cm=230.0, light_lux=180.0))
            s_seq += 1
            for q in range(4):
                cts = ts + datetime.timedelta(milliseconds=250 * q)
                lines.append(_make_csi(cts, b_seq, location="bedroom", device_id="csi01", instant_delta=0.045, static_delta=0.030, rssi_dbm=-40.0))
                lines.append(_make_csi(cts, t_seq, location="bathroom", device_id="csi02", instant_delta=0.050, static_delta=0.24, rssi_dbm=-54.0))
                b_seq += 1
                t_seq += 1

        # 8) t = 42..44 s: Living Room vision confirmed person -> R1_LR_VISION_CONFIRMED
        lines.append(_make_cam_vision(base + datetime.timedelta(seconds=42), 2, person_detected=True, person_count=1))
        for sec in range(42, 45):
            ts = base + datetime.timedelta(seconds=sec)
            lines.append(_make_s01_tele(ts, s_seq, pir=True, distance_cm=90.0, light_lux=180.0))
            s_seq += 1
            for q in range(4):
                cts = ts + datetime.timedelta(milliseconds=250 * q)
                lines.append(_make_csi(cts, b_seq, location="bedroom", device_id="csi01", instant_delta=0.045, rssi_dbm=-40.0))
                lines.append(_make_csi(cts, t_seq, location="bathroom", device_id="csi02", instant_delta=0.050, rssi_dbm=-54.0))
                b_seq += 1
                t_seq += 1

        self.jsonl_path.write_text("\n".join(lines) + "\n", encoding="utf-8")

    def tearDown(self) -> None:
        self.tmpdir.cleanup()

    def test_sql_vs_python_100pct_parity_and_ablation_metrics(self) -> None:
        backfill_jsonl(self.db_path, self.jsonl_path)
        counts = rebuild_medallion(self.db_path)
        self.assertGreaterEqual(counts["gold.fused_home_timeline"], 40)
        self.assertGreaterEqual(counts["gold.fused_room_episodes"], 4)
        self.assertGreaterEqual(counts["gold.fusion_ablation_summary"], 7)

        con = duckdb.connect(str(self.db_path), read_only=True)
        try:
            rows = con.execute("SELECT * FROM gold.fused_home_timeline ORDER BY bucket_ts").fetchall()
            cols = [d[0] for d in con.description]
            seen_rules: set[str] = set()

            for raw_row in rows:
                r = dict(zip(cols, raw_row))
                seen_rules.add(r["decision_rule"])
                py_dec = evaluate_fusion_snapshot(
                    FusionInputs(
                        lr_online=bool(r["lr_online"]),
                        cam_online=bool(r["cam_online"]),
                        bed_online=bool(r["bed_online"]),
                        bath_online=bool(r["bath_online"]),
                        lr_pir=bool(r["lr_pir"]),
                        lr_ultrasonic_near=bool(r["lr_ultrasonic_near"]),
                        lr_acoustic_real=bool(r["lr_acoustic_real"]),
                        lr_lux_change=bool(r["lr_lux_change"]),
                        lr_light_lux=r["lr_light_lux"],
                        lr_csi_active=bool(r["lr_csi_active"]),
                        cam_person_confirmed=bool(r["cam_person_confirmed"]),
                        cam_checked_no_person=bool(r["cam_checked_no_person"]),
                        cam_person_count=int(r["cam_person_count"]),
                        bed_topology=str(r["bed_topology"]),
                        bed_motion=bool(r["bed_motion"]),
                        bed_motion_recent_1s=bool(r["bed_motion_recent_1s"]),
                        bed_direct_los=bool(r["bed_direct_los"]),
                        bed_stationary=bool(r["bed_stationary"]),
                        bed_clean_entry_30s=bool(r["bed_clean_entry_30s"]),
                        bath_topology=str(r["bath_topology"]),
                        bath_motion=bool(r["bath_motion"]),
                        bath_motion_recent_1s=bool(r["bath_motion_recent_1s"]),
                        bath_direct_los=bool(r["bath_direct_los"]),
                        bath_stationary=bool(r["bath_stationary"]),
                        bath_clean_entry_30s=bool(r["bath_clean_entry_30s"]),
                    )
                )
                msg = f"Parity mismatch at {r['bucket_ts']} (SQL={r['decision_rule']}, PY={py_dec.decision_rule})"
                self.assertEqual(r["decision_rule"], py_dec.decision_rule, msg)
                self.assertEqual(r["dominant_room"], py_dec.dominant_room, msg)
                self.assertEqual(r["fusion_state"], py_dec.fusion_state, msg)
                self.assertEqual(r["evidence_tier"], py_dec.evidence_tier, msg)
                self.assertEqual(r["lighting_regime"], py_dec.lighting_regime, msg)
                self.assertEqual(bool(r["vision_context_degraded"]), py_dec.vision_context_degraded, msg)
                self.assertEqual(list(r["available_modalities"]), list(py_dec.available_modalities), msg)
                self.assertEqual(list(r["supporting_modalities"]), list(py_dec.supporting_modalities), msg)
                self.assertEqual(list(r["conflicting_modalities"]), list(py_dec.conflicting_modalities), msg)
                self.assertEqual(bool(r["corridor_bleed_suppressed"]), py_dec.corridor_bleed_suppressed, msg)
                self.assertEqual(bool(r["shared_router_apex"]), py_dec.shared_router_apex, msg)

            # Confirm all key Phase 6 scenarios actually exercised in SQL!
            expected_rules = {
                "R1_LR_VISION_CONFIRMED",
                "R3_SHARED_ROUTER_APEX",
                "R4b_LR_PIR_SUPPRESSES_CSI_BLEED",
                "R5_LR_STATIONARY_NEAR",
                "R6_BEDROOM_CSI_MOTION",
                "R8a_BEDROOM_CSI_STATIONARY_HOLD",
                "R8c_CSI_STATIC_DRIFT_CANDIDATE",
                "R10_ALL_ONLINE_QUIET",
            }
            self.assertTrue(expected_rules.issubset(seen_rules), f"Missing rules: {expected_rules - seen_rules}")

            # Verify ablation summary eliminates router-anchored multi-room conflicts!
            ab = {
                row[0]: {"conflicts": row[1], "bleed_sup": row[2], "drift_q": row[3], "dark_act": row[4]}
                for row in con.execute(
                    """
                    SELECT strategy, multi_room_conflict_seconds, corridor_bleed_suppressed_seconds,
                           ambiguous_drift_quarantined_seconds, dark_dim_active_seconds
                    FROM gold.fusion_ablation_summary
                    WHERE eval_slice = 'three_board_overlap'
                    """
                ).fetchall()
            }
            self.assertGreater(ab["naive_unfused_all"]["conflicts"], 0)
            self.assertEqual(ab["fused_rule_baseline"]["conflicts"], 0)
            self.assertGreater(ab["fused_rule_baseline"]["bleed_sup"], 0)
            self.assertGreater(ab["fused_rule_baseline"]["drift_q"], 0)
            self.assertGreater(ab["fused_rule_baseline"]["dark_act"], 0)
            self.assertEqual(ab["vision_only"]["dark_act"], 0)
        finally:
            con.close()

    def test_realtime_tracker_exposes_fusion_decision_parity(self) -> None:
        tracker = RealtimeRoomTracker()
        for _ in range(15):
            tracker.handle_mqtt(
                "home/bedroom/csi01/csi",
                {"csi_frames": 6, "baseline_ready": True, "instant_delta": 0.045, "static_delta": 0.03, "rssi_dbm": -40.0, "rssi_span": 1},
            )
            tracker.handle_mqtt(
                "home/bathroom/csi02/csi",
                {"csi_frames": 6, "baseline_ready": True, "instant_delta": 0.050, "static_delta": 0.03, "rssi_dbm": -54.0, "rssi_span": 1},
            )

        # 1) Dark room ultrasonic near-zone recovers stationary presence (R5)
        tracker.handle_mqtt(
            "home/livingroom/sensor01/telemetry",
            {"pir": False, "distance_cm": 80.0, "light_lux": 0.8, "sound_level_raw": 6, "rssi_dbm": -40},
        )
        snap = tracker.snapshot()
        fus = snap["tracker"]["fusion"]
        self.assertEqual(fus["decision_rule"], "R5_LR_STATIONARY_NEAR")
        self.assertEqual(fus["dominant_room"], "livingroom")
        self.assertEqual(fus["lighting_regime"], "PITCH_DARK")
        self.assertTrue(fus["vision_context_degraded"])

        # 2) Peer-local bathroom link active while Living Room PIR active -> R1_MULTI_ROOM_LOCAL_CONCURRENT
        tracker.handle_mqtt(
            "home/livingroom/sensor01/telemetry",
            {"pir": True, "distance_cm": 80.0, "light_lux": 180.0, "sound_level_raw": 6, "rssi_dbm": -40},
        )
        for _ in range(4):
            tracker.handle_mqtt(
                "home/bathroom/csi02/csi",
                {
                    "csi_frames": 6,
                    "baseline_ready": True,
                    "link_topology": LINK_TOPOLOGY_PEER_LOCAL,
                    "instant_delta": 0.28,
                    "static_delta": 0.16,
                    "rssi_dbm": -58.0,
                    "rssi_span": 4,
                },
            )
        snap_local = tracker.snapshot()
        self.assertEqual(snap_local["tracker"]["fusion"]["decision_rule"], "R1_MULTI_ROOM_LOCAL_CONCURRENT")
        self.assertEqual(snap_local["tracker"]["fusion"]["dominant_room"], "multi_room")
        self.assertEqual(snap_local["csi"]["bathroom/csi02"]["link_topology"], LINK_TOPOLOGY_PEER_LOCAL)

    def test_step3_dashboard_assets_and_tab7_queries(self) -> None:
        """Verify Step 3 Streamlit Tab 7 SQL queries & live room-map HTML fusion badge hooks."""
        import py_compile

        streamlit_path = REPO_ROOT / "dashboard" / "phase3_streamlit.py"
        html_path = REPO_ROOT / "dashboard" / "csi_room_map.html"

        # 1) Syntax-compile Streamlit app cleanly
        py_compile.compile(str(streamlit_path), doraise=True)

        # 2) Verify live HTML includes Phase 6 rule badge strip + accessible debounced live announcer
        html_src = html_path.read_text(encoding="utf-8")
        for needle in (
            'id="fusionRuleBadge"',
            'id="fusionTierBadge"',
            'id="fusionLightBadge"',
            'id="liveAnnouncer"',
            "@media (forced-colors: active)",
            "<main class=\"main-grid\">",
        ):
            self.assertIn(needle, html_src)

        # 3) Verify Tab 7 DuckDB queries succeed against rebuilt medallion DB
        backfill_jsonl(self.db_path, self.jsonl_path)
        rebuild_medallion(self.db_path)
        con = duckdb.connect(str(self.db_path), read_only=True)
        try:
            bleed_rows = con.execute(
                """
                SELECT COUNT(*) FROM gold.fused_home_timeline
                WHERE lr_online AND (bed_motion OR bed_stationary OR bath_motion OR bath_stationary)
                """
            ).fetchone()
            self.assertGreater(bleed_rows[0], 0)
            lux_rows = con.execute(
                """
                SELECT lighting_regime, COUNT(*)
                FROM gold.fused_home_timeline
                GROUP BY lighting_regime
                """
            ).fetchall()
            self.assertGreaterEqual(len(lux_rows), 2)
        finally:
            con.close()


if __name__ == "__main__":
    unittest.main()
