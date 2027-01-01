"""Unit tests for Phase 5 Real-Time Multi-Room Movement & Fresnel CSI Tracker."""

from __future__ import annotations

import pathlib
import sys
import unittest

REPO_ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from dashboard.csi_room_map_server import OnlineCsiNodeState, RealtimeRoomTracker


class TestRealtimeRoomMap(unittest.TestCase):
    def test_online_csi_node_distinguishes_quiet_off_axis_and_direct_los(self) -> None:
        node = OnlineCsiNodeState("bedroom", "csi01")
        t = 1000.0
        # 20 calm baseline samples
        for i in range(20):
            st = node.ingest_csi(
                {
                    "csi_frames": 6,
                    "baseline_ready": True,
                    "instant_delta": 0.045 + (0.002 if i % 2 else -0.002),
                    "static_delta": 0.030,
                    "rssi_dbm": -40.0,
                    "rssi_span": 1,
                },
                t + i * 0.25,
            )
        self.assertEqual(st["geometry_tag"], "QUIET")

        # 3 consecutive off-axis motion packets (steady RSSI)
        for j in range(3):
            st = node.ingest_csi(
                {
                    "csi_frames": 6,
                    "baseline_ready": True,
                    "instant_delta": 0.22,
                    "static_delta": 0.06,
                    "rssi_dbm": -40.0,
                    "rssi_span": 1,
                },
                t + 6.0 + j * 0.25,
            )
        self.assertEqual(st["geometry_tag"], "OFF_AXIS_MULTIPATH")
        self.assertGreater(st["instant_z"], 5.0)

        # Direct-LOS crossing (high instant_delta + RSSI shadowing dip >= 2.5 dB)
        for j in range(3):
            st = node.ingest_csi(
                {
                    "csi_frames": 6,
                    "baseline_ready": True,
                    "instant_delta": 0.28,
                    "static_delta": 0.14,
                    "rssi_dbm": -45.0,
                    "rssi_span": 4,
                },
                t + 7.5 + j * 0.25,
            )
        self.assertEqual(st["geometry_tag"], "DIRECT_LOS_CROSSING")

    def test_tracker_moves_from_living_room_to_bedroom_and_bathroom(self) -> None:
        tracker = RealtimeRoomTracker()
        # Establish quiet baselines for bedroom & bathroom
        for i in range(15):
            tracker.handle_mqtt(
                "home/bedroom/csi01/csi",
                {"csi_frames": 6, "baseline_ready": True, "instant_delta": 0.045, "static_delta": 0.03, "rssi_dbm": -40.0, "rssi_span": 1},
            )
            tracker.handle_mqtt(
                "home/bathroom/csi02/csi",
                {"csi_frames": 6, "baseline_ready": True, "instant_delta": 0.050, "static_delta": 0.03, "rssi_dbm": -54.0, "rssi_span": 1},
            )

        # 1) Active in Living Room
        tracker.handle_mqtt(
            "home/livingroom/sensor01/telemetry",
            {"pir": True, "distance_cm": 90.0, "light_lux": 120.0, "sound_level_raw": 10, "rssi_dbm": -41},
        )
        snap1 = tracker.snapshot()
        self.assertTrue(snap1["tracker"]["active"])
        self.assertIn("LIVING ROOM", snap1["tracker"]["zone"])

        # 2) Exclusive strong Direct-LOS crossing into Bedroom (with Living Room quiet) pulls tracker to bedroom
        tracker.sensor01["pir"] = False
        tracker.sensor01["last_pir_epoch"] = 0.0
        tracker.sensor01["is_near_zone"] = False
        for _ in range(4):
            tracker.handle_mqtt(
                "home/bedroom/csi01/csi",
                {"csi_frames": 6, "baseline_ready": True, "instant_delta": 0.30, "static_delta": 0.15, "rssi_dbm": -46.0, "rssi_span": 5},
            )
        snap2 = tracker.snapshot()
        self.assertEqual(snap2["tracker"]["active_room"], "bedroom")
        self.assertIn("BEDROOM", snap2["tracker"]["zone"])
        self.assertLess(snap2["tracker"]["x"], snap1["tracker"]["x"])

    def test_shared_router_apex_and_livingroom_pir_disambiguation(self) -> None:
        tracker = RealtimeRoomTracker()
        # Calm baselines on both CSI links
        for _ in range(15):
            tracker.handle_mqtt(
                "home/bedroom/csi01/csi",
                {"csi_frames": 6, "baseline_ready": True, "instant_delta": 0.045, "static_delta": 0.03, "rssi_dbm": -40.0, "rssi_span": 1},
            )
            tracker.handle_mqtt(
                "home/bathroom/csi02/csi",
                {"csi_frames": 6, "baseline_ready": True, "instant_delta": 0.050, "static_delta": 0.07, "rssi_dbm": -54.0, "rssi_span": 1},
            )

        # Classic ESP32 quiet static_delta drift (0.11) must stay QUIET, not false STATIONARY_PRESENCE
        for _ in range(3):
            tracker.handle_mqtt(
                "home/bathroom/csi02/csi",
                {"csi_frames": 6, "baseline_ready": True, "instant_delta": 0.050, "static_delta": 0.11, "rssi_dbm": -54.0, "rssi_span": 1},
            )
        self.assertEqual(tracker.snapshot()["csi"]["bathroom/csi02"]["geometry_tag"], "QUIET")

        # 1) Living Room PIR active + Bathroom csi02 spiking simultaneously -> stays LIVING ROOM (near-beam crossing)
        tracker.handle_mqtt(
            "home/livingroom/sensor01/telemetry",
            {"pir": True, "distance_cm": 95.0, "light_lux": 120.0, "sound_level_raw": 10, "rssi_dbm": -41},
        )
        for _ in range(3):
            tracker.handle_mqtt(
                "home/bathroom/csi02/csi",
                {"csi_frames": 6, "baseline_ready": True, "instant_delta": 0.25, "static_delta": 0.16, "rssi_dbm": -58.0, "rssi_span": 4},
            )
        snap_lr = tracker.snapshot()
        self.assertEqual(snap_lr["tracker"]["active_room"], "livingroom")
        self.assertEqual(snap_lr["tracker"]["disambiguation"], "livingroom_sensor_priority")

        # 2) Living Room sensor01 offline/quiet, BOTH csi01 AND csi02 spike together -> Shared Router Apex (Living Room/Hall)
        tracker.sensor01["pir"] = False
        tracker.sensor01["last_pir_epoch"] = 0.0
        tracker.sensor01["is_near_zone"] = False
        for _ in range(4):
            tracker.handle_mqtt(
                "home/bedroom/csi01/csi",
                {"csi_frames": 6, "baseline_ready": True, "instant_delta": 0.26, "static_delta": 0.16, "rssi_dbm": -45.0, "rssi_span": 4},
            )
            tracker.handle_mqtt(
                "home/bathroom/csi02/csi",
                {"csi_frames": 6, "baseline_ready": True, "instant_delta": 0.26, "static_delta": 0.16, "rssi_dbm": -58.0, "rssi_span": 4},
            )
        snap_apex = tracker.snapshot()
        self.assertEqual(snap_apex["tracker"]["active_room"], "livingroom")
        self.assertEqual(snap_apex["tracker"]["disambiguation"], "shared_router_apex")
        self.assertIn("Shared Router Apex", snap_apex["tracker"]["zone"])

    def test_peer_local_tx_rx_roles_and_concurrent_multi_room(self) -> None:
        tracker = RealtimeRoomTracker()
        tracker.handle_mqtt(
            "home/bathroom/csi02/status",
            {
                "device_id": "csi02",
                "location": "bathroom",
                "status": "online",
                "role": "wifi_csi_peer_tx",
                "link_topology": "peer_local",
                "tx_hz": 25.0,
                "ip": "192.168.0.250",
            },
        )
        tracker.handle_mqtt(
            "home/bedroom/csi01/status",
            {
                "device_id": "csi01",
                "location": "bedroom",
                "status": "online",
                "role": "wifi_csi_peer_rx",
                "link_topology": "peer_local",
                "ip": "192.168.0.85",
            },
        )
        for _ in range(15):
            tracker.handle_mqtt(
                "home/bedroom/csi01/csi",
                {
                    "csi_frames": 6,
                    "baseline_ready": True,
                    "link_topology": "peer_local",
                    "instant_delta": 0.040,
                    "static_delta": 0.030,
                    "rssi_dbm": -58.0,
                    "rssi_span": 1,
                },
            )
        snap_quiet = tracker.snapshot()
        self.assertEqual(snap_quiet["csi"]["bathroom/csi02"]["geometry_tag"], "PEER_TX_ACTIVE")
        self.assertEqual(snap_quiet["csi"]["bedroom/csi01"]["link_topology"], "peer_local")

        # Concurrent Living Room PIR + peer_local Bedroom/Bathroom motion triggers R1_MULTI_ROOM_LOCAL_CONCURRENT
        tracker.handle_mqtt(
            "home/livingroom/sensor01/telemetry",
            {"pir": True, "distance_cm": 90.0, "light_lux": 120.0, "sound_level_raw": 10, "rssi_dbm": -41},
        )
        for _ in range(3):
            tracker.handle_mqtt(
                "home/bedroom/csi01/csi",
                {
                    "csi_frames": 6,
                    "baseline_ready": True,
                    "link_topology": "peer_local",
                    "instant_delta": 0.28,
                    "static_delta": 0.16,
                    "rssi_dbm": -63.0,
                    "rssi_span": 4,
                },
            )
        snap_multi = tracker.snapshot()
        self.assertEqual(snap_multi["tracker"]["fusion"]["decision_rule"], "R1_MULTI_ROOM_LOCAL_CONCURRENT")
        self.assertIn("MULTI-ROOM", snap_multi["tracker"]["zone"])


if __name__ == "__main__":
    unittest.main()
