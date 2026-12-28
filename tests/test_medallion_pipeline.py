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
        finally:
            con.close()


if __name__ == "__main__":
    unittest.main()
