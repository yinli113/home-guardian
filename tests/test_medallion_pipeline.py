"""Unit tests for Phase 3 DuckDB Bronze/Silver/Gold Medallion pipeline.

Verifies:
  1. Idempotent Bronze ingestion (no duplicate rows on repeated backfill).
  2. Pre-NTP timestamp fallback (epoch_s < 1700000000 -> fallback_received_at).
  3. Step-aware + cross-modal ultrasonic filter:
     - Uncorroborated 1-sample spike (56 -> 230 -> 58, PIR=false) => SPIKE_FILTERED
     - Real fast step exit (56 -> 230 -> 230 -> 230) => STEP_DEPART (zero ratchet deadlock)
     - Real fast step enter (230 -> 56 -> 56 -> 56) => STEP_ENTER
     - PIR-corroborated fast pass-through (230 -> 14 -> 230, PIR=true) => FAST_CROSSING preserved
  4. Stuck sound_do false-alarm isolation vs. real analog clap detection (AO >= 80).
  5. Gold occupancy sessions, spatial zone transitions, false-alarm audit, and LWT hourly health.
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

from data_pipeline.bronze_ingestor import backfill_jsonl
from data_pipeline.build_medallion import rebuild_medallion


def _make_telemetry_line(
    ts: datetime.datetime,
    seq: int,
    *,
    distance_cm: float | None = 230.0,
    pir: bool = False,
    light_lux: float = 250.0,
    sound_level_raw: int = 5,
    sound_do: bool = True,
    state: str = "MONITORING",
    ntp_synced: bool = True,
    epoch_s: int | None = None,
    ultrasonic_ok: bool = True,
    bh1750_ok: bool = True,
) -> str:
    ep = int(ts.timestamp()) if epoch_s is None else epoch_s
    payload = {
        "schema_version": "1.1",
        "msg_type": "telemetry",
        "event": None,
        "device_id": "sensor01",
        "location": "livingroom",
        "uptime_ms": seq * 1000,
        "utc_iso8601": ts.astimezone(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        if ntp_synced
        else None,
        "epoch_s": ep,
        "ntp_synced": ntp_synced,
        "sequence_id": seq,
        "state": state,
        "pir": pir,
        "distance_cm": distance_cm,
        "light_lux": light_lux,
        "sound_level_raw": sound_level_raw,
        "sound_do": sound_do,
        "rssi_dbm": -38,
        "mqtt_connected": True,
        "health": {"ultrasonic_ok": ultrasonic_ok, "bh1750_ok": bh1750_ok},
    }
    envelope = {
        "topic": "home/livingroom/sensor01/telemetry",
        "received_at": ts.isoformat(timespec="milliseconds"),
        "payload": payload,
    }
    return json.dumps(envelope, separators=(",", ":"))


def _make_event_line(
    ts: datetime.datetime,
    seq: int,
    event_name: str,
    *,
    distance_cm: float | None = 230.0,
    pir: bool = False,
    sound_level_raw: int = 5,
    sound_do: bool = True,
) -> str:
    payload = {
        "schema_version": "1.1",
        "msg_type": "event",
        "event": event_name,
        "device_id": "sensor01",
        "location": "livingroom",
        "uptime_ms": seq * 1000 + 200,
        "utc_iso8601": ts.astimezone(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "epoch_s": int(ts.timestamp()),
        "ntp_synced": True,
        "sequence_id": seq,
        "state": "MONITORING",
        "pir": pir,
        "distance_cm": distance_cm,
        "light_lux": 250.0,
        "sound_level_raw": sound_level_raw,
        "sound_do": sound_do,
        "rssi_dbm": -38,
        "mqtt_connected": True,
        "health": {"ultrasonic_ok": True, "bh1750_ok": True},
    }
    envelope = {
        "topic": "home/livingroom/sensor01/event",
        "received_at": ts.isoformat(timespec="milliseconds"),
        "payload": payload,
    }
    return json.dumps(envelope, separators=(",", ":"))


def _make_status_line(ts: datetime.datetime, status: str) -> str:
    payload: dict = {"device_id": "sensor01", "location": "livingroom", "status": status}
    if status == "online":
        payload.update(
            {
                "fw_name": "07_multisensor_mqtt",
                "fw_version": "0.1.1",
                "ip": "192.168.0.170",
                "rssi_dbm": -38,
                "ntp_synced": False,
                "utc_iso8601": None,
            }
        )
    envelope = {
        "topic": "home/livingroom/sensor01/status",
        "received_at": ts.isoformat(timespec="milliseconds"),
        "payload": payload,
    }
    return json.dumps(envelope, separators=(",", ":"))


def _make_vision_line(
    ts: datetime.datetime,
    seq: int,
    *,
    trigger_event: str = "PIR_MOTION_START",
    trigger_source_device: str = "sensor01",
    person_detected: bool = True,
    person_count: int = 1,
    max_person_conf: float | None = 0.84,
    cx: float = 0.52,
    cy: float = 0.61,
) -> str:
    detections = []
    detected_classes: list[str] = []
    if person_detected and person_count > 0:
        detections.append(
            {
                "class": "person",
                "class_id": 0,
                "conf": max_person_conf or 0.84,
                "cx": cx,
                "cy": cy,
                "w": 0.30,
                "h": 0.50,
            }
        )
        detected_classes = ["person"]

    payload = {
        "schema_version": "1.0",
        "msg_type": "vision_detection",
        "device_id": "cam01",
        "location": "livingroom",
        "utc_iso8601": ts.astimezone(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "epoch_s": int(ts.timestamp()),
        "sequence_id": seq,
        "trigger_source_device": trigger_source_device,
        "trigger_event": trigger_event,
        "trigger_ts": ts.astimezone(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "camera_sensor": "GC0308",
        "image_width": 640,
        "image_height": 480,
        "jpeg_bytes": 19500,
        "camera_capture_ms": 270,
        "http_fetch_ms": 350.0,
        "inference_ms": 21.5,
        "total_latency_ms": 372.0,
        "model": "yolo11n.pt",
        "device_backend": "mps",
        "conf_threshold": 0.35,
        "person_detected": person_detected,
        "person_count": person_count if person_detected else 0,
        "object_count": len(detections),
        "max_person_conf": max_person_conf if person_detected else None,
        "detected_classes": detected_classes,
        "detections": detections,
    }
    envelope = {
        "topic": "home/livingroom/cam01/vision",
        "received_at": ts.isoformat(timespec="milliseconds"),
        "payload": payload,
    }
    return json.dumps(envelope, separators=(",", ":"))


class TestMedallionPipeline(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = pathlib.Path(self.tmpdir.name) / "test.duckdb"
        self.jsonl_path = pathlib.Path(self.tmpdir.name) / "synthetic_test.jsonl"

        base = datetime.datetime(2026, 12, 28, 4, 0, 0, tzinfo=datetime.timezone.utc)
        lines: list[str] = []

        # Online status birth message
        lines.append(_make_status_line(base, "online"))

        # seq 1: Pre-NTP WARMUP packet (epoch_s = 3)
        lines.append(
            _make_telemetry_line(
                base + datetime.timedelta(seconds=1),
                1,
                distance_cm=230.0,
                state="WARMUP",
                ntp_synced=False,
                epoch_s=3,
            )
        )

        # seq 2..4: Quiet empty wall at 230 cm
        for s in (2, 3, 4):
            lines.append(_make_telemetry_line(base + datetime.timedelta(seconds=s), s, distance_cm=230.0))

        # seq 5: PIR-corroborated fast crossing dip (230 -> 14 -> 230)
        lines.append(
            _make_telemetry_line(
                base + datetime.timedelta(seconds=5),
                5,
                distance_cm=14.0,
                pir=True,
            )
        )
        lines.append(
            _make_event_line(
                base + datetime.timedelta(seconds=5, milliseconds=150),
                105,
                "PIR_MOTION_START",
                distance_cm=14.0,
                pir=True,
            )
        )

        # seq 6..8: Back at wall 230 cm
        for s in (6, 7, 8):
            lines.append(_make_telemetry_line(base + datetime.timedelta(seconds=s), s, distance_cm=230.0))

        # seq 9..13: Real step enter to 56 cm, then uncorroborated 1-sample spike to 230 cm at seq 11!
        lines.append(_make_telemetry_line(base + datetime.timedelta(seconds=9), 9, distance_cm=56.0))
        lines.append(_make_telemetry_line(base + datetime.timedelta(seconds=10), 10, distance_cm=56.0))
        # Uncorroborated spike (PIR=False, neighbors both ~57)
        lines.append(_make_telemetry_line(base + datetime.timedelta(seconds=11), 11, distance_cm=230.0))
        lines.append(_make_telemetry_line(base + datetime.timedelta(seconds=12), 12, distance_cm=58.0))
        lines.append(_make_telemetry_line(base + datetime.timedelta(seconds=13), 13, distance_cm=57.0))

        # Stuck sound_do false alarm at seq 12 vs real loud clap at seq 13
        lines.append(
            _make_event_line(
                base + datetime.timedelta(seconds=12, milliseconds=200),
                112,
                "SOUND_EVENT",
                distance_cm=58.0,
                sound_level_raw=5,
                sound_do=True,
            )
        )
        lines.append(
            _make_event_line(
                base + datetime.timedelta(seconds=13, milliseconds=200),
                113,
                "SOUND_EVENT",
                distance_cm=57.0,
                sound_level_raw=1486,
                sound_do=True,
            )
        )

        # seq 14..17: Real fast step departure (57 -> 230 -> 230 -> 230 -> 230): must NOT ratchet-lock!
        for s in (14, 15, 16, 17):
            lines.append(_make_telemetry_line(base + datetime.timedelta(seconds=s), s, distance_cm=230.0))

        # LWT offline status after unplug
        lines.append(_make_status_line(base + datetime.timedelta(seconds=40), "offline"))

        self.jsonl_path.write_text("\n".join(lines) + "\n", encoding="utf-8")

    def tearDown(self) -> None:
        self.tmpdir.cleanup()

    def test_idempotent_bronze_and_silver_gold_rules(self) -> None:
        # 1. Backfill twice -> second run inserts 0 duplicates
        read1, ins1 = backfill_jsonl(self.db_path, self.jsonl_path)
        read2, ins2 = backfill_jsonl(self.db_path, self.jsonl_path)
        self.assertEqual(read1, ins1)
        self.assertEqual(read2, read1)
        self.assertEqual(ins2, 0)

        counts = rebuild_medallion(self.db_path)
        self.assertEqual(counts["bronze.mqtt_raw"], read1)
        self.assertEqual(counts["silver.malformed_raw"], 0)
        self.assertEqual(counts["silver.device_status"], 2)

        con = duckdb.connect(str(self.db_path), read_only=True)
        try:
            # 2. Pre-NTP warmup packet resolved via fallback_received_at
            pre_ntp = con.execute(
                """
                SELECT ts_source, is_pre_ntp, is_warmup
                FROM silver.sensor_readings
                WHERE sequence_id = 1
                """
            ).fetchone()
            self.assertEqual(pre_ntp, ("fallback_received_at", True, True))

            # 3. Ultrasonic filter tags & cleaned values
            tags = dict(
                con.execute(
                    """
                    SELECT sequence_id, (distance_filter_tag, distance_cm_clean)
                    FROM silver.sensor_readings
                    WHERE msg_type = 'telemetry'
                    """
                ).fetchall()
            )
            # seq 5: PIR-corroborated fast crossing MUST be preserved as 14.0
            self.assertEqual(tags[5], ("FAST_CROSSING", 14.0))
            # seq 9: real step enter to 56.0 accepted immediately
            self.assertEqual(tags[9], ("STEP_ENTER", 56.0))
            # seq 11: uncorroborated 1-sample spike (56 -> 230 -> 58) cleaned to midpoint 57.0
            self.assertEqual(tags[11], ("SPIKE_FILTERED", 57.0))
            # seq 14 & 15: real step exit (57 -> 230 -> 230) accepted immediately (zero lockup!)
            self.assertEqual(tags[14], ("STEP_DEPART", 230.0))
            self.assertEqual(tags[15], ("VALID", 230.0))

            # 4. Stuck sound_do spam vs real analog clap
            sound_rows = dict(
                con.execute(
                    """
                    SELECT sequence_id, (sound_do_stuck_flag, is_acoustic_real, is_false_sound_event)
                    FROM silver.sensor_readings
                    WHERE sequence_id IN (112, 113)
                    """
                ).fetchall()
            )
            self.assertEqual(sound_rows[112], (True, False, True))
            self.assertEqual(sound_rows[113], (False, True, False))

            # 5. Gold false-alarm audit & hourly health LWT drop count
            fa = con.execute(
                """
                SELECT false_sound_do_stuck_events, verified_real_sound_events,
                       ultrasonic_spikes_removed, ultrasonic_fast_crossings_preserved
                FROM gold.false_alarm_breakdown
                """
            ).fetchone()
            self.assertEqual(fa, (1, 1, 1, 1))

            health = con.execute(
                """
                SELECT online_events, lwt_offline_drops, latest_fw_version
                FROM gold.device_health_hourly
                """
            ).fetchone()
            self.assertEqual(health, (1, 1, "0.1.1"))

            # Gold sessions & zone transitions non-empty
            self.assertGreaterEqual(counts["gold.occupancy_sessions"], 1)
            self.assertGreaterEqual(counts["gold.zone_transitions"], 3)
            self.assertEqual(counts["silver.vision_detections"], 0)
        finally:
            con.close()

    def test_phase4_vision_detections_and_cam_yolo_gold_enrichment(self) -> None:
        base = datetime.datetime(2026, 12, 30, 1, 0, 0, tzinfo=datetime.timezone.utc)
        vision_jsonl = pathlib.Path(self.tmpdir.name) / "vision_events.jsonl"
        # First backfill base sensor session
        backfill_jsonl(self.db_path, self.jsonl_path)

        # Add 2 vision detections:
        # 1) Person confirmed +1 s after the PIR fast-crossing at base+5s (2026-12-28T04:00:05Z)
        sensor_base = datetime.datetime(2026, 12, 28, 4, 0, 0, tzinfo=datetime.timezone.utc)
        v_lines = [
            _make_vision_line(
                sensor_base + datetime.timedelta(seconds=6),
                1,
                trigger_event="PIR_MOTION_START",
                person_detected=True,
                person_count=1,
                max_person_conf=0.88,
                cx=0.75,
                cy=0.82,
            ),
            # 2) Empty snapshot on a later unrelated sound trigger
            _make_vision_line(
                base + datetime.timedelta(seconds=10),
                2,
                trigger_event="SOUND_EVENT",
                person_detected=False,
                person_count=0,
                max_person_conf=None,
            ),
        ]
        vision_jsonl.write_text("\n".join(v_lines) + "\n", encoding="utf-8")
        read_v, ins_v = backfill_jsonl(self.db_path, vision_jsonl)
        self.assertEqual((read_v, ins_v), (2, 2))

        counts = rebuild_medallion(self.db_path)
        self.assertEqual(counts["silver.vision_detections"], 2)
        self.assertEqual(counts["gold.vision_trigger_accuracy"], 2)

        con = duckdb.connect(str(self.db_path), read_only=True)
        try:
            # Verify silver.vision_detections parsed centroids cleanly
            person_row = con.execute(
                """
                SELECT person_detected, person_count, primary_person_cx, primary_person_cy, camera_sensor
                FROM silver.vision_detections
                WHERE sequence_id = 1
                """
            ).fetchone()
            self.assertEqual(person_row, (True, 1, 0.75, 0.82, "GC0308"))

            empty_row = con.execute(
                """
                SELECT person_detected, person_count, primary_person_cx, primary_person_cy
                FROM silver.vision_detections
                WHERE sequence_id = 2
                """
            ).fetchone()
            self.assertEqual(empty_row, (False, 0, None, None))

            # Verify 'cam_yolo' appended to gold.occupancy_sessions and gold.zone_transitions
            sess = con.execute(
                """
                SELECT vision_person_confirmed, vision_max_person_count, evidence_sources
                FROM gold.occupancy_sessions
                WHERE vision_person_confirmed = TRUE
                """
            ).fetchall()
            self.assertGreaterEqual(len(sess), 1)
            self.assertIn("cam_yolo", sess[0][2])

            trans = con.execute(
                """
                SELECT to_zone, vision_person_confirmed, evidence_sources
                FROM gold.zone_transitions
                WHERE vision_person_confirmed = TRUE
                """
            ).fetchall()
            self.assertGreaterEqual(len(trans), 1)
            self.assertIn("cam_yolo", trans[0][2])

            # Verify gold.vision_trigger_accuracy confirmation rates
            acc = dict(
                con.execute(
                    """
                    SELECT trigger_event, person_confirmation_rate_pct
                    FROM gold.vision_trigger_accuracy
                    """
                ).fetchall()
            )
            self.assertEqual(acc["PIR_MOTION_START"], 100.0)
            self.assertEqual(acc["SOUND_EVENT"], 0.0)
        finally:
            con.close()

    def test_phase5_wifi_csi_silver_geometry_and_multimodal_gold(self) -> None:
        """Verify Silver CSI baseline/median/hysteresis/geometry & Gold wifi_csi enrichment (synthetic fixture)."""
        backfill_jsonl(self.db_path, self.jsonl_path)

        sensor_base = datetime.datetime(2026, 12, 28, 4, 0, 0, tzinfo=datetime.timezone.utc)
        csi_jsonl = pathlib.Path(self.tmpdir.name) / "csi_events.jsonl"
        lines: list[str] = []

        def make_csi(
            ts: datetime.datetime,
            seq: int,
            *,
            location: str,
            device_id: str,
            csi_frames: int = 6,
            baseline_ready: bool = True,
            instant_delta: float | None = 0.045,
            static_delta: float | None = 0.030,
            rssi_dbm: float = -40.0,
            rssi_span: int = 1,
        ) -> str:
            payload = {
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
                "csi_frames": csi_frames,
                "fwi_frames": 0,
                "csi_dropped": 0,
                "baseline_ready": baseline_ready,
                "instant_delta": instant_delta,
                "instant_peak": None if instant_delta is None else round(instant_delta * 1.2, 4),
                "static_delta": static_delta,
                "static_peak": None if static_delta is None else round(static_delta * 1.15, 4),
                "rssi_dbm": rssi_dbm,
                "rssi_min": None if csi_frames == 0 else int(round(rssi_dbm)) - rssi_span,
                "rssi_max": None if csi_frames == 0 else int(round(rssi_dbm)),
                "rssi_span": None if csi_frames == 0 else rssi_span,
                "noise_floor_dbm": None if csi_frames == 0 else -97.0,
                "mean_amp": None if csi_frames == 0 else 15.0,
                "band_low": None if csi_frames == 0 else 1.02,
                "band_mid": None if csi_frames == 0 else 0.98,
                "band_high": None if csi_frames == 0 else 1.00,
                "subcarrier_std": None if csi_frames == 0 else 0.24,
            }
            return json.dumps(
                {
                    "topic": f"home/{location}/{device_id}/csi",
                    "received_at": (ts + datetime.timedelta(milliseconds=40)).isoformat(timespec="milliseconds"),
                    "payload": payload,
                },
                separators=(",", ":"),
            )

        # 1) Living room CSI corroborating sensor01 fast crossing @ base+5s
        seq = 1
        for i in range(20):
            ts = sensor_base - datetime.timedelta(seconds=5) + datetime.timedelta(milliseconds=250 * i)
            lines.append(make_csi(ts, seq, location="livingroom", device_id="csi_lr", instant_delta=0.045, rssi_dbm=-36.0))
            seq += 1
        # Direct-LOS crossing burst right at base+4.5s..6.0s (large instant_delta + -5 dB RSSI dip)
        for i in range(6):
            ts = sensor_base + datetime.timedelta(seconds=4, milliseconds=500 + 250 * i)
            lines.append(
                make_csi(
                    ts,
                    seq,
                    location="livingroom",
                    device_id="csi_lr",
                    instant_delta=0.26,
                    static_delta=0.18,
                    rssi_dbm=-41.5,
                    rssi_span=4,
                )
            )
            seq += 1

        # 2) Bedroom csi01: quiet baseline -> single-packet glitch (suppressed by med3!)
        #    -> off-axis multipath -> hysteresis tail -> stationary presence -> 0-frame heartbeat
        b_seq = 1
        t0 = sensor_base
        # Warmup row
        lines.append(make_csi(t0, b_seq, location="bedroom", device_id="csi01", baseline_ready=False, instant_delta=0.05))
        b_seq += 1
        # 20 quiet rows (alternating 0.042/0.048)
        for i in range(1, 21):
            ts = t0 + datetime.timedelta(milliseconds=250 * i)
            val = 0.042 if i % 2 == 0 else 0.048
            lines.append(make_csi(ts, b_seq, location="bedroom", device_id="csi01", instant_delta=val, static_delta=0.030, rssi_dbm=-58.0))
            b_seq += 1
        # Single isolated 1-sample RF spike -> 3-sample rolling median MUST suppress it back to QUIET
        lines.append(make_csi(t0 + datetime.timedelta(milliseconds=250 * 21), b_seq, location="bedroom", device_id="csi01", instant_delta=0.35, rssi_dbm=-58.0))
        b_seq += 1
        for i in range(22, 26):
            ts = t0 + datetime.timedelta(milliseconds=250 * i)
            lines.append(make_csi(ts, b_seq, location="bedroom", device_id="csi01", instant_delta=0.045, static_delta=0.030, rssi_dbm=-58.0))
            b_seq += 1
        # Off-axis multipath burst (high CSI instant_delta, steady RSSI = -58.0 dBm, span = 1)
        for i in range(26, 30):
            ts = t0 + datetime.timedelta(milliseconds=250 * i)
            lines.append(make_csi(ts, b_seq, location="bedroom", device_id="csi01", instant_delta=0.22, static_delta=0.08, rssi_dbm=-58.0, rssi_span=1))
            b_seq += 1
        # Hysteresis sustain tail (instant_delta=0.095 -> below high threshold 0.14, above low 0.09, within 1 s of high)
        for i in range(30, 32):
            ts = t0 + datetime.timedelta(milliseconds=250 * i)
            lines.append(make_csi(ts, b_seq, location="bedroom", device_id="csi01", instant_delta=0.095, static_delta=0.06, rssi_dbm=-58.0, rssi_span=1))
            b_seq += 1
        # Calm down, then sustained stationary presence (low instant_delta=0.045, high static_delta=0.16)
        for i in range(32, 36):
            ts = t0 + datetime.timedelta(milliseconds=250 * i)
            lines.append(make_csi(ts, b_seq, location="bedroom", device_id="csi01", instant_delta=0.045, static_delta=0.030, rssi_dbm=-58.0))
            b_seq += 1
        for i in range(36, 41):
            ts = t0 + datetime.timedelta(milliseconds=250 * i)
            lines.append(make_csi(ts, b_seq, location="bedroom", device_id="csi01", instant_delta=0.045, static_delta=0.165, rssi_dbm=-58.0))
            b_seq += 1
        # 0-frame heartbeat
        lines.append(
            make_csi(
                t0 + datetime.timedelta(milliseconds=250 * 42),
                b_seq,
                location="bedroom",
                device_id="csi01",
                csi_frames=0,
                instant_delta=None,
                static_delta=None,
                rssi_dbm=-58.0,
            )
        )

        # 3) Bathroom csi02 quiet node + online status
        lines.append(
            json.dumps(
                {
                    "topic": "home/bathroom/csi02/status",
                    "received_at": t0.isoformat(timespec="milliseconds"),
                    "payload": {
                        "device_id": "csi02",
                        "location": "bathroom",
                        "status": "online",
                        "role": "wifi_csi",
                        "fw_name": "10_wifi_csi_mqtt",
                        "fw_version": "0.1.0",
                        "ip": "192.168.0.250",
                        "rssi_dbm": -52,
                        "ntp_synced": True,
                        "utc_iso8601": t0.strftime("%Y-%m-%dT%H:%M:%S.000Z"),
                    },
                },
                separators=(",", ":"),
            )
        )
        for i in range(10):
            ts = t0 + datetime.timedelta(milliseconds=250 * i)
            lines.append(make_csi(ts, i + 1, location="bathroom", device_id="csi02", instant_delta=0.045, static_delta=0.030, rssi_dbm=-52.0))

        csi_jsonl.write_text("\n".join(lines) + "\n", encoding="utf-8")
        backfill_jsonl(self.db_path, csi_jsonl)

        counts = rebuild_medallion(self.db_path)
        self.assertGreaterEqual(counts["silver.csi_readings"], 75)
        self.assertGreaterEqual(counts["gold.csi_activity_1m"], 3)
        self.assertGreaterEqual(counts["gold.room_presence_1m"], 3)

        con = duckdb.connect(str(self.db_path), read_only=True)
        try:
            # 1) Isolated single-packet glitch at b_seq=22 must be smoothed away to QUIET
            glitch_tag = con.execute(
                "SELECT csi_geometry_tag FROM silver.csi_readings WHERE device_id = 'csi01' AND sequence_id = 22"
            ).fetchone()
            self.assertEqual(glitch_tag, ("QUIET",))

            # 2) Verify distinct geometry tags across bedroom csi01
            bed_tags = dict(
                con.execute(
                    """
                    SELECT csi_geometry_tag, COUNT(*)
                    FROM silver.csi_readings
                    WHERE device_id = 'csi01'
                    GROUP BY csi_geometry_tag
                    """
                ).fetchall()
            )
            self.assertEqual(bed_tags.get("WARMUP"), 1)
            self.assertEqual(bed_tags.get("NO_CSI_FRAMES"), 1)
            self.assertGreaterEqual(bed_tags.get("OFF_AXIS_MULTIPATH", 0), 5)  # 4 burst + hysteresis tail
            self.assertGreaterEqual(bed_tags.get("STATIONARY_PRESENCE", 0), 3)

            # 3) Unclipped robust z-score (> 10.0 during big Direct-LOS crossing on csi_lr!)
            lr_max_z, lr_los_cnt = con.execute(
                """
                SELECT MAX(instant_z), COUNT(*) FILTER (WHERE csi_geometry_tag = 'DIRECT_LOS_CROSSING')
                FROM silver.csi_readings
                WHERE device_id = 'csi_lr'
                """
            ).fetchone()
            self.assertGreater(lr_max_z, 10.0)
            self.assertGreaterEqual(lr_los_cnt, 4)

            # 4) Gold occupancy_sessions & zone_transitions append 'wifi_csi'
            sess = con.execute(
                "SELECT evidence_sources, csi_corroborated FROM gold.occupancy_sessions WHERE csi_corroborated = TRUE"
            ).fetchall()
            self.assertGreaterEqual(len(sess), 1)
            self.assertIn("wifi_csi", sess[0][0])

            trans = con.execute(
                "SELECT evidence_sources, csi_direct_los FROM gold.zone_transitions WHERE csi_corroborated = TRUE"
            ).fetchall()
            self.assertGreaterEqual(len(trans), 1)
            self.assertIn("wifi_csi", trans[0][0])
            self.assertTrue(any(r[1] for r in trans))

            # 5) Multi-room gold.room_presence_1m covers livingroom, bedroom, bathroom
            rooms = {
                r[0]
                for r in con.execute("SELECT DISTINCT location FROM gold.room_presence_1m").fetchall()
            }
            self.assertTrue({"livingroom", "bedroom", "bathroom"}.issubset(rooms))

            # 6) gold.device_health_hourly tracks csi01 & csi02 RF frames
            csi_health = dict(
                con.execute(
                    "SELECT device_id, csi_frames_total FROM gold.device_health_hourly WHERE device_id IN ('csi01', 'csi02')"
                ).fetchall()
            )
            self.assertGreater(csi_health["csi01"], 200)
            self.assertEqual(csi_health["csi02"], 60)
        finally:
            con.close()


if __name__ == "__main__":
    unittest.main()
