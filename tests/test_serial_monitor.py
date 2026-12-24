import importlib.util
from pathlib import Path
import unittest

MODULE_PATH = Path(__file__).resolve().parents[1] / "dashboard" / "serial_monitor.py"
SPEC = importlib.util.spec_from_file_location("serial_monitor", MODULE_PATH)
assert SPEC is not None and SPEC.loader is not None
serial_monitor = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(serial_monitor)


class TestSerialMonitorParser(unittest.TestCase):
    def setUp(self) -> None:
        self.state = serial_monitor.new_initial_state("/dev/cu.usbmodem5D610967321", 115200)

    def test_parses_real_boot_provenance_banner(self) -> None:
        banner_lines = [
            "========================================",
            "TillYes Home Guardian — Boot Provenance",
            "FW_NAME:     01_pir",
            "FW_VERSION:  0.1.0",
            "GIT_SHA:     b8b9aa3",
            "BUILT:       Dec 24 2026 11:17:06",
            "FQBN:        esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default",
            "PIR_PIN:     GPIO 4 (INPUT)",
            "WARMUP_MS:   30000",
            "INIT_STATE:  LOW",
            "========================================",
        ]
        for line in banner_lines:
            serial_monitor.parse_serial_line(line, self.state, received_at="11:27:00")

        prov = self.state["provenance"]
        self.assertEqual(prov["FW_NAME"], "01_pir")
        self.assertEqual(prov["FW_VERSION"], "0.1.0")
        self.assertEqual(prov["GIT_SHA"], "b8b9aa3")
        self.assertEqual(prov["BUILT"], "Dec 24 2026 11:17:06")
        self.assertEqual(prov["INIT_STATE"], "LOW")
        self.assertEqual(self.state["sensor"]["motion"], "LOW")
        self.assertEqual(len(self.state["raw_lines"]), len(banner_lines))

    def test_warmup_and_ready_phase_transitions(self) -> None:
        serial_monitor.parse_serial_line(
            "[t=506 ms] [WARMUP] Stabilising PIR for 30 s. Edges tagged [WARMUP].",
            self.state,
            received_at="11:27:01",
        )
        self.assertEqual(self.state["sensor"]["phase"], "WARMUP")
        self.assertEqual(self.state["sensor"]["last_t_ms"], 506)

        serial_monitor.parse_serial_line(
            "[t=30506 ms] [READY] Warm-up complete (30 s elapsed). Tracking motion edges.",
            self.state,
            received_at="11:27:31",
        )
        self.assertEqual(self.state["sensor"]["phase"], "READY")
        self.assertEqual(self.state["sensor"]["last_t_ms"], 30506)

    def test_rising_and_falling_edges_event_and_warmup(self) -> None:
        serial_monitor.parse_serial_line(
            "[t=4100 ms] [WARMUP] RISING_EDGE (LOW -> HIGH) | motion=DETECTED | quiet_for_ms=3594 | events=0",
            self.state,
            received_at="11:27:05",
        )
        self.assertEqual(self.state["sensor"]["motion"], "HIGH")
        self.assertEqual(self.state["sensor"]["warmup_edges"], 1)
        self.assertEqual(self.state["sensor"]["events"], 0)

        serial_monitor.parse_serial_line(
            "[t=34150 ms] [EVENT] RISING_EDGE (LOW -> HIGH) | motion=DETECTED | quiet_for_ms=30050 | events=1",
            self.state,
            received_at="11:27:35",
        )
        self.assertEqual(self.state["sensor"]["phase"], "READY")
        self.assertEqual(self.state["sensor"]["motion"], "HIGH")
        self.assertEqual(self.state["sensor"]["events"], 1)
        self.assertEqual(self.state["sensor"]["last_quiet_ms"], 30050)

        serial_monitor.parse_serial_line(
            "[t=37250 ms] [EVENT] FALLING_EDGE (HIGH -> LOW) | motion=CLEARED | active_for_ms=3100 | events=1",
            self.state,
            received_at="11:27:38",
        )
        self.assertEqual(self.state["sensor"]["motion"], "LOW")
        self.assertEqual(self.state["sensor"]["last_active_ms"], 3100)
        self.assertEqual(len(self.state["events"]), 3)
        self.assertEqual(self.state["events"][-1]["edge"], "FALLING")

    def test_unrecognised_rom_lines_do_not_corrupt_state(self) -> None:
        self.state["sensor"]["motion"] = "LOW"
        self.state["sensor"]["phase"] = "READY"
        self.state["sensor"]["events"] = 2

        result = serial_monitor.parse_serial_line(
            "ESP-ROM:esp32s3-20210327",
            self.state,
            received_at="11:27:40",
        )
        self.assertEqual(result["kind"], "raw")
        self.assertEqual(self.state["sensor"]["motion"], "LOW")
        self.assertEqual(self.state["sensor"]["phase"], "READY")
        self.assertEqual(self.state["sensor"]["events"], 2)
        self.assertEqual(self.state["raw_lines"][-1]["line"], "ESP-ROM:esp32s3-20210327")


if __name__ == "__main__":
    unittest.main()
