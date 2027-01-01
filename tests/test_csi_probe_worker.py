"""Unit tests for Phase 5 Auto-Discovering LAN Wi-Fi CSI UDP Probe Worker."""

from __future__ import annotations

import pathlib
import sys
import unittest

REPO_ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from data_pipeline.csi_probe_worker import (
    CsiTargetRegistry,
    is_local_lan_ip,
    parse_csi_status,
    parse_static_target,
)


class TestCsiProbeWorker(unittest.TestCase):
    def test_is_local_lan_ip_guard(self) -> None:
        self.assertTrue(is_local_lan_ip("192.168.0.85"))
        self.assertTrue(is_local_lan_ip("10.0.0.12"))
        self.assertTrue(is_local_lan_ip("127.0.0.1"))
        self.assertFalse(is_local_lan_ip("8.8.8.8"))
        self.assertFalse(is_local_lan_ip("1.1.1.1"))
        self.assertFalse(is_local_lan_ip("not-an-ip"))

    def test_parse_csi_status_ignores_non_csi_nodes(self) -> None:
        sensor_payload = {
            "device_id": "sensor01",
            "location": "livingroom",
            "status": "online",
            "fw_name": "07_multisensor_mqtt",
            "ip": "192.168.0.170",
        }
        cam_payload = {
            "device_id": "cam01",
            "location": "livingroom",
            "status": "online",
            "fw_name": "09_cam_snapshot",
            "ip": "192.168.0.179",
        }
        self.assertIsNone(parse_csi_status("home/livingroom/sensor01/status", sensor_payload))
        self.assertIsNone(parse_csi_status("home/livingroom/cam01/status", cam_payload))

    def test_parse_csi_status_online_offline_and_security_guard(self) -> None:
        online_payload = {
            "device_id": "csi01",
            "location": "bedroom",
            "status": "online",
            "role": "wifi_csi",
            "fw_name": "10_wifi_csi_mqtt",
            "chip": "ESP32-S3",
            "ip": "192.168.0.85",
            "udp_probe_port": 3333,
            "channel": 1,
        }
        tgt = parse_csi_status("home/bedroom/csi01/status", online_payload)
        self.assertIsNotNone(tgt)
        assert tgt is not None
        self.assertTrue(tgt.online)
        self.assertEqual((tgt.location, tgt.device_id, tgt.ip, tgt.udp_port), ("bedroom", "csi01", "192.168.0.85", 3333))

        offline_payload = {"device_id": "csi01", "location": "bedroom", "status": "offline"}
        off = parse_csi_status("home/bedroom/csi01/status", offline_payload)
        self.assertIsNotNone(off)
        assert off is not None
        self.assertFalse(off.online)

        bad_payload = dict(online_payload, ip="8.8.4.4")
        with self.assertRaises(ValueError):
            parse_csi_status("home/bedroom/csi01/status", bad_payload)

    def test_registry_handles_discovery_ip_change_and_lwt_offline(self) -> None:
        reg = CsiTargetRegistry()
        t1 = parse_csi_status(
            "home/bedroom/csi01/status",
            {"device_id": "csi01", "location": "bedroom", "status": "online", "role": "wifi_csi", "ip": "192.168.0.85"},
        )
        t2 = parse_csi_status(
            "home/bathroom/csi02/status",
            {"device_id": "csi02", "location": "bathroom", "status": "online", "role": "wifi_csi", "ip": "192.168.0.250"},
        )
        assert t1 is not None and t2 is not None
        changed1, _ = reg.update(t1)
        changed2, _ = reg.update(t2)
        self.assertTrue(changed1 and changed2)
        self.assertEqual([t.device_id for t in reg.active_targets()], ["csi02", "csi01"])

        # Duplicate retained status -> no state change
        changed_dup, _ = reg.update(t1)
        self.assertFalse(changed_dup)

        # LWT offline pauses probing only for that node
        t1_off = parse_csi_status(
            "home/bedroom/csi01/status",
            {"device_id": "csi01", "location": "bedroom", "status": "offline"},
        )
        assert t1_off is not None
        changed_off, _ = reg.update(t1_off)
        self.assertTrue(changed_off)
        self.assertEqual([t.device_id for t in reg.active_targets()], ["csi02"])

    def test_parse_static_target(self) -> None:
        tgt = parse_static_target("192.168.0.85:3333", 1)
        self.assertEqual((tgt.ip, tgt.udp_port), ("192.168.0.85", 3333))
        with self.assertRaises(ValueError):
            parse_static_target("93.184.216.34:3333", 2)

    def test_peer_local_nodes_are_not_udp_probed(self) -> None:
        reg = CsiTargetRegistry()
        # Previously router-anchored csi01 gets probed...
        t_router = parse_csi_status(
            "home/bedroom/csi01/status",
            {"device_id": "csi01", "location": "bedroom", "status": "online", "role": "wifi_csi", "ip": "192.168.0.85"},
        )
        assert t_router is not None
        reg.update(t_router)
        self.assertEqual([t.device_id for t in reg.active_targets()], ["csi01"])

        # Switching to 11_peer_local_csi automatically pauses UDP probing for both TX and RX
        t_rx = parse_csi_status(
            "home/bedroom/csi01/status",
            {
                "device_id": "csi01",
                "location": "bedroom",
                "status": "online",
                "role": "wifi_csi_peer_rx",
                "link_topology": "peer_local",
                "fw_name": "11_peer_local_csi",
                "ip": "192.168.0.85",
            },
        )
        t_tx = parse_csi_status(
            "home/bathroom/csi02/status",
            {
                "device_id": "csi02",
                "location": "bathroom",
                "status": "online",
                "role": "wifi_csi_peer_tx",
                "link_topology": "peer_local",
                "fw_name": "11_peer_local_csi",
                "ip": "192.168.0.250",
            },
        )
        assert t_rx is not None and t_tx is not None
        self.assertFalse(t_rx.online)
        self.assertFalse(t_tx.online)
        reg.update(t_rx)
        reg.update(t_tx)
        self.assertEqual(reg.active_targets(), [])


if __name__ == "__main__":
    unittest.main()
