"""Unit tests for Phase 6 Step 4 Ground-Truth Scenario Labeler & Honest Evaluation."""

from __future__ import annotations

import datetime
import json
import pathlib
import sys
import tempfile
import unittest

REPO_ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from data_pipeline.bronze_ingestor import compute_ingest_id, insert_bronze_batch
from data_pipeline.build_medallion import connect_with_retry, init_schema, rebuild_medallion
from data_pipeline.label_session import (
    SCENARIO_CATALOG,
    append_labels_jsonl,
    load_labels_jsonl,
    make_label_record,
    upsert_labels_duckdb,
)


def _iso(dt: datetime.datetime) -> str:
    return dt.astimezone(datetime.timezone.utc).isoformat(timespec="milliseconds")


class TestGroundTruthEvaluation(unittest.TestCase):
    def _build_synthetic_multimodal_db(self, db_path: pathlib.Path) -> datetime.datetime:
        """Create a synthetic 5-scenario multimodal walk-test in a temp DuckDB.

        Timeline (starting t0 = 2027-01-01T06:00:00Z):
          - [0..4]   EMPTY_QUIET        : all sensors quiet (baseline)
          - [10..14] LIVING_MOVING      : sensor01 PIR + near ultrasonic + cam01 person
          - [20..24] LIVING_STATIONARY  : sensor01 PIR=False, ultrasonic near (85 cm vs 220 cm wall)
          - [30..34] BED_BATH_CORRIDOR  : sensor01 quiet, bedroom/csi01 peer_local DIRECT_LOS_CROSSING
          - [40..44] DARK_ROOM_MOTION   : light_lux=3.0 (PITCH_DARK), PIR=True, cam01 person=False
        """
        init_schema(db_path)
        t0 = datetime.datetime(2027, 1, 1, 6, 0, 0, tzinfo=datetime.timezone.utc)
        rows = []

        def add_msg(ts: datetime.datetime, topic: str, payload: dict) -> None:
            ts_s = _iso(ts)
            p_json = json.dumps(payload, separators=(",", ":"))
            rows.append((compute_ingest_id(topic, ts_s, p_json), ts_s, topic, p_json, "synthetic_test"))

        # Online status for sensor01, cam01, csi01 (peer_local), csi02 (peer_tx)
        t_boot = t0 - datetime.timedelta(seconds=20)
        add_msg(t_boot, "home/livingroom/sensor01/status", {"status": "online", "fw_version": "0.1.1", "ip": "192.168.0.170"})
        add_msg(t_boot, "home/livingroom/cam01/status", {"status": "online", "fw_version": "0.1.1", "ip": "192.168.0.179"})
        add_msg(
            t_boot,
            "home/bedroom/csi01/status",
            {"status": "online", "role": "wifi_csi_peer_rx", "link_topology": "peer_local", "ip": "192.168.0.85"},
        )

        # Warm up ultrasonic wall baseline (220 cm) & CSI quiet baseline (-58 dBm, delta 0.04) before t0
        for s in range(-20, 48):
            ts = t0 + datetime.timedelta(seconds=s)
            pir = (10 <= s <= 14) or (40 <= s <= 44)
            dist = 85.0 if ((10 <= s <= 14) or (20 <= s <= 24)) else 220.0
            lux = 3.0 if (40 <= s <= 44) else 140.0
            add_msg(
                ts,
                "home/livingroom/sensor01/telemetry",
                {
                    "schema_version": "1.0",
                    "msg_type": "telemetry",
                    "device_id": "sensor01",
                    "location": "livingroom",
                    "utc_iso8601": _iso(ts),
                    "epoch_s": int(ts.timestamp()),
                    "ntp_synced": True,
                    "sequence_id": s + 100,
                    "uptime_ms": (s + 30) * 1000,
                    "pir": pir,
                    "distance_cm": dist,
                    "light_lux": lux,
                    "sound_level_raw": 12,
                    "sound_do": True,
                    "rssi_dbm": -42,
                    "state": "MOTION_ACTIVE" if pir else "IDLE",
                },
            )

            # 4 Hz peer_local CSI stream on bedroom/csi01
            bed_active = 30 <= s <= 34
            for sub in range(4):
                ts_csi = ts + datetime.timedelta(milliseconds=sub * 250)
                add_msg(
                    ts_csi,
                    "home/bedroom/csi01/csi",
                    {
                        "schema_version": "1.2",
                        "msg_type": "csi",
                        "device_id": "csi01",
                        "location": "bedroom",
                        "link_topology": "peer_local",
                        "utc_iso8601": _iso(ts_csi),
                        "epoch_s": int(ts_csi.timestamp()),
                        "ntp_synced": True,
                        "sequence_id": (s + 100) * 4 + sub,
                        "uptime_ms": (s + 30) * 1000 + sub * 250,
                        "ch": 1,
                        "csi_frames": 6,
                        "fwi_frames": 0,
                        "csi_dropped": 0,
                        "baseline_ready": True,
                        "instant_delta": 0.28 if bed_active else 0.04,
                        "instant_peak": 0.35 if bed_active else 0.05,
                        "static_delta": 0.16 if bed_active else 0.03,
                        "static_peak": 0.20 if bed_active else 0.04,
                        "rssi_dbm": -64.0 if bed_active else -58.0,
                        "rssi_min": -66 if bed_active else -58,
                        "rssi_max": -61 if bed_active else -58,
                        "rssi_span": 5 if bed_active else 0,
                        "noise_floor_dbm": -97.0,
                        "mean_amp": 12.5,
                        "band_low": 0.8,
                        "band_mid": 1.0,
                        "band_high": 1.2,
                        "subcarrier_std": 0.28,
                    },
                )

            # cam01 YOLO confirms person in bright LIVING_MOVING (s=10) and fails in DARK_ROOM_MOTION (s=40)
            if s == 10:
                add_msg(
                    ts,
                    "home/livingroom/cam01/vision",
                    {
                        "schema_version": "1.1",
                        "msg_type": "vision",
                        "device_id": "cam01",
                        "location": "livingroom",
                        "utc_iso8601": _iso(ts),
                        "epoch_s": int(ts.timestamp()),
                        "trigger_event": "PIR_MOTION_START",
                        "person_detected": True,
                        "person_count": 1,
                        "owner_detected": True,
                        "guest_count": 0,
                        "unverified_person_count": 0,
                        "max_person_conf": 0.91,
                        "inference_ms": 22.0,
                        "total_latency_ms": 140.0,
                    },
                )
            elif s == 40:
                add_msg(
                    ts,
                    "home/livingroom/cam01/vision",
                    {
                        "schema_version": "1.1",
                        "msg_type": "vision",
                        "device_id": "cam01",
                        "location": "livingroom",
                        "utc_iso8601": _iso(ts),
                        "epoch_s": int(ts.timestamp()),
                        "trigger_event": "PIR_MOTION_START",
                        "person_detected": False,
                        "person_count": 0,
                        "max_person_conf": None,
                        "inference_ms": 20.0,
                        "total_latency_ms": 135.0,
                    },
                )

        insert_bronze_batch(db_path, rows)
        return t0

    def test_empty_labels_produce_zero_rows_without_errors(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = pathlib.Path(td) / "test.duckdb"
            self._build_synthetic_multimodal_db(db_path)
            counts = rebuild_medallion(db_path)
            self.assertEqual(counts["bronze.ground_truth_labels"], 0)
            self.assertEqual(counts["gold.fusion_eval_summary"], 0)
            self.assertEqual(counts["gold.fusion_eval_by_scenario"], 0)

    def test_idempotent_jsonl_roundtrip_and_honest_multimodal_eval_metrics(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = pathlib.Path(td) / "test.duckdb"
            jsonl_path = pathlib.Path(td) / "labels.jsonl"
            t0 = self._build_synthetic_multimodal_db(db_path)

            intervals = [
                ("EMPTY_QUIET", 0, 4),
                ("LIVING_MOVING", 10, 14),
                ("LIVING_STATIONARY", 20, 24),
                ("BED_BATH_CORRIDOR", 30, 34),
                ("DARK_ROOM_MOTION", 40, 44),
            ]
            recs = [
                make_label_record(
                    session_id="walk_test_01",
                    scenario_code=code,
                    start_dt=t0 + datetime.timedelta(seconds=a),
                    end_dt=t0 + datetime.timedelta(seconds=b),
                    link_topology="peer_local",
                )
                for code, a, b in intervals
            ]
            self.assertEqual(append_labels_jsonl(recs, jsonl_path), 5)
            loaded = load_labels_jsonl(jsonl_path)
            self.assertEqual(len(loaded), 5)

            # Idempotent upsert: first insert = 5, second insert = 0
            self.assertEqual(upsert_labels_duckdb(loaded, db_path), 5)
            self.assertEqual(upsert_labels_duckdb(loaded, db_path), 0)

            counts = rebuild_medallion(db_path)
            self.assertEqual(counts["bronze.ground_truth_labels"], 5)
            self.assertGreater(counts["gold.fusion_eval_summary"], 0)
            self.assertGreater(counts["gold.fusion_eval_by_scenario"], 0)

            con = connect_with_retry(db_path, read_only=True)
            try:
                summary = {
                    r[0]: {
                        "labeled": r[1],
                        "tp": r[2],
                        "fp": r[3],
                        "fn": r[4],
                        "tn": r[5],
                        "prec": r[6],
                        "rec": r[7],
                        "f1": r[8],
                        "fpr": r[9],
                        "room_acc": r[10],
                    }
                    for r in con.execute(
                        """
                        SELECT strategy, labeled_seconds, tp, fp, fn, tn,
                               precision_pct, recall_pct, f1_pct, false_alarm_rate_pct, room_accuracy_pct
                        FROM gold.fusion_eval_summary
                        WHERE eval_slice = 'all_labeled_sessions'
                        """
                    ).fetchall()
                }

                # Total labeled = 25 s (5 empty + 20 occupied)
                self.assertEqual(summary["fused_rule_baseline"]["labeled"], 25)
                # Fused rule baseline beats every single modality on recall & room accuracy, with 0% FPR!
                self.assertEqual(summary["fused_rule_baseline"]["fp"], 0)
                self.assertEqual(summary["fused_rule_baseline"]["fpr"], 0.0)
                self.assertGreater(summary["fused_rule_baseline"]["rec"], summary["pir_only"]["rec"])
                self.assertGreater(summary["fused_rule_baseline"]["rec"], summary["ultrasonic_only"]["rec"])
                self.assertGreater(summary["fused_rule_baseline"]["rec"], summary["vision_only"]["rec"])
                self.assertGreater(summary["fused_rule_baseline"]["rec"], summary["csi_only_unfused"]["rec"])
                self.assertGreaterEqual(summary["fused_rule_baseline"]["room_acc"], 90.0)

                # Per-scenario complementarity verification:
                by_scen = {
                    (r[0], r[1]): r[2]
                    for r in con.execute(
                        "SELECT scenario_code, strategy, scenario_correct_pct FROM gold.fusion_eval_by_scenario"
                    ).fetchall()
                }
                # Stationary Living Room: PIR blind (0%), Ultrasonic + Fused recover (100%)
                self.assertEqual(by_scen[("LIVING_STATIONARY", "pir_only")], 0.0)
                self.assertEqual(by_scen[("LIVING_STATIONARY", "ultrasonic_only")], 100.0)
                self.assertEqual(by_scen[("LIVING_STATIONARY", "fused_rule_baseline")], 100.0)
                # Dark Room Motion: Vision blind (0%), PIR + Fused succeed (100%)
                self.assertEqual(by_scen[("DARK_ROOM_MOTION", "vision_only")], 0.0)
                self.assertEqual(by_scen[("DARK_ROOM_MOTION", "pir_only")], 100.0)
                self.assertEqual(by_scen[("DARK_ROOM_MOTION", "fused_rule_baseline")], 100.0)
                # Bedroom/Bathroom Corridor: PIR blind (0%), peer_local CSI + Fused succeed!
                self.assertEqual(by_scen[("BED_BATH_CORRIDOR", "pir_only")], 0.0)
                self.assertGreaterEqual(by_scen[("BED_BATH_CORRIDOR", "fused_rule_baseline")], 80.0)
            finally:
                con.close()

    def test_scenario_catalog_validation(self) -> None:
        self.assertIn("EMPTY_QUIET", SCENARIO_CATALOG)
        self.assertIn("BED_BATH_CORRIDOR", SCENARIO_CATALOG)
        t0 = datetime.datetime(2027, 1, 1, 6, 0, 0, tzinfo=datetime.timezone.utc)
        with self.assertRaises(ValueError):
            make_label_record(session_id="s1", scenario_code="UNKNOWN_CODE", start_dt=t0, end_dt=t0 + datetime.timedelta(seconds=5))
        with self.assertRaises(ValueError):
            make_label_record(session_id="s1", scenario_code="EMPTY_QUIET", start_dt=t0, end_dt=t0)


if __name__ == "__main__":
    unittest.main()
