# Changelog

All notable changes to `tillyes-home-guardian` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Added
- `firmware/experiments/08_wifi_csi_probe/08_wifi_csi_probe.ino` (`v0.1.0`) & `secrets.h.example`: real 52-subcarrier IEEE 802.11 LLTF Wi-Fi CSI capture (BSSID-filtered, `WIFI_PS_NONE`, AGC-normalized) alongside `PIR` (`GPIO 4`).
- `dashboard/csi_monitor_server.py` & `dashboard/csi_monitor.html`: live 30 Hz UDP probe + 52-subcarrier CSI spectrum, waterfall heatmap, and CSI-vs-RSSI-vs-PIR comparison dashboard (`http://127.0.0.1:8768/`) with Pause/Resume & baseline calibration.
- `dashboard/mqtt_monitor_server.py` & `dashboard/mqtt_monitor.html`: Phase 2 live wireless MQTT activity & LWT dashboard (`http://127.0.0.1:8767/`).
- `mqtt/mosquitto.conf`: local-first LAN Mosquitto broker config (`listener 1883 0.0.0.0`, `persistence false`, verbose logging).
- `firmware/experiments/07_multisensor_mqtt/07_multisensor_mqtt.ino` (`v0.1.0`) & `secrets.h.example`: full 4-sensor telemetry + event streaming over Wi-Fi/MQTT with UTC NTP timestamps, RSSI, 1024 B packet buffer, and retained Last Will & Testament (`online`/`offline`).
- `firmware/experiments/06_wifi_ntp/06_wifi_ntp.ino` (`v0.1.0`) & `secrets.h.example`: non-blocking Wi-Fi station + RSSI + UTC NTP sync + `ADC1_CH9` (`GPIO 10`) coexistence test sketch with full provenance banner.
- `firmware/experiments/05_multisensor/05_multisensor.ino` (`v0.1.2`): full 4-sensor non-blocking integration (`PIR` ISR on `GPIO 4`, `HC-SR04 / RCWL-9603D` median-filtered distance on `GPIO 5/6`, `GY-302 BH1750` I²C `0x23` on `GPIO 8/9` with auto-recovery, `KY-037`/`KY-038` mic on `GPIO 10` `ADC1_CH9` + `GPIO 7` `DO`) emitting Phase-2-ready JSON telemetry and event streams.
- `firmware/experiments/00_diagnostics/00_diagnostics.ino` (`v0.1.0`): ESP32-based rail voltmeter + I²C scanner + ultrasonic/mic/PIR wiring diagnostic sketch.
- `dashboard/lesson5_monitor.html` and `dashboard/lesson5_monitor_server.py`: live multisensor SSE dashboard on `http://127.0.0.1:8765/` with wall-clock `HH:MM:SS` chart timestamps, hover crosshair, and `received_at` JSONL recording.
- `docs/wiring/05_multisensor_breadboard.html`: interactive single-breadboard top-row wiring diagram.
- `dashboard/serial_monitor.py`: zero-dependency localhost web monitor board for Lesson 1 (`unittest` coverage in `tests/test_serial_monitor.py`).

### Verified (Hardware)
- **Wi-Fi CSI preview hardware-validated (`2026-12-27`):** `08_wifi_csi_probe` `v0.1.0` flashed to `/dev/cu.usbmodem5D610967321`; verified live 52-subcarrier LLTF CSI frames (`ch=1`, `rssi=-27 dBm`, `nf=-97 dBm`, `fwi=0`, ~14–20 Hz via 30 Hz Mac UDP probe) showing clear frequency-selective multipath interference while coarse RSSI stayed flat at `-27 dBm`.
- **Phase 2 Lesson 3 live MQTT validated (`2026-12-27`):** `07_multisensor_mqtt` `v0.1.0` (`GIT_SHA: 326772d-dirty`) flashed to `/dev/cu.usbmodem5D610967321` and validated streaming live JSON `v1.1` packets wirelessly over Wi-Fi to Mosquitto `192.168.0.24:1883` (`status` retained `"online"`, `telemetry` at 1 Hz in `STATE: MONITORING` with UTC NTP & RSSI `-33 dBm`, `event` triggers). Noted `KY-037`/`KY-038` trimmer pot set slightly past threshold (`sound_do: true` at `sound_level_raw: 4`).
- **Phase 2 Lesson 1 complete (`2026-12-27`):** `06_wifi_ntp` `v0.1.0` (`GIT_SHA: 326772d-dirty`, `BUILT: Dec 27 2026 16:31:32`) flashed and hardware-validated on `/dev/cu.usbmodem5D610967321`: recovered cleanly from initial router association refusal via non-blocking reconnect, connected at `192.168.0.170` (`-31` to `-34 dBm`), synced UTC wall clock via NTP (`2026-12-27T09:12:27Z`), and maintained steady `mic_adc1_raw` (`283–286`) on `GPIO 10` (`ADC1_CH9`) with `272,956 B` free heap.
- **Phase 1 Lesson 5 complete (`2026-12-27`):** `05_multisensor` `v0.1.2` compiled, flashed (`esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default`, `COM` port `/dev/cu.usbmodem5D610967321`), and hardware-validated with all 4 sensors streaming simultaneously (`STATE: MONITORING`) on a replacement breadboard (previous breadboard had a dead `+` rail clip).
- Confirmed `HC-SR04 / RCWL-9603D` (`M1=0 M2=0`) operates cleanly on 3.3V (`+` rail) with no voltage divider required.
- Confirmed `MIC_AO` on `GPIO 10` (`ADC1_CH9`) for top-row breadboard compatibility and 100% Wi-Fi safety in Phase 2.
- Confirmed `Adafruit Feather ESP32 V2` (with STEMMA QT I²C cable) from hardware photo.
- Recorded baseline sensor behavior: PIR highly sensitive to motion (blind to stationary people), HC-SR04 jumps high on fast/angled motion (filter in Phase 3), BH1750 steady lux baseline with clean shadow/light response, KY-037/038 low sensitivity without AGC (needs lower `SOUND_EVENT_P2P_THRESH`).

### Planned
- **Phase 2 — IoT Networking (Local-First):** Wi-Fi station + RSSI + NTP sync, local Mosquitto MQTT broker on macOS, JSON telemetry over MQTT with Last Will & Testament (LWT).

## [0.2.0] - 2026-12-23

### Added
- `firmware/experiments/01_pir/01_pir.ino` (`0.1.0`): non-blocking `millis()` PIR edge-detection sketch with 30 s warm-up tagging and structured boot provenance banner (**Compilation Verified** via `arduino-cli`, 284,795 B flash / 22,460 B RAM).
- `docs/wiring/01_pir_wiring.md`: verified `YD-ESP32-S3` N16R8 ↔ `HC-SR501` wiring diagram, pin table, controls guide, safety checklist, and reserved-pin reference.
- `docs/lessons/01_pir_motion.md`: complete 15-section Phase 1, Lesson 1 study guide and prediction-first experiment log.

### Changed
- Relocated canonical repository to `/Users/yinli/Desktop/tillyes-home-guardian`.
- Updated `docs/hardware/hardware_inventory.md` and `PROJECT_STATUS.md` with photo-verified hardware details, bridged `IN-OUT` jumper status, macOS `COM` port (`/dev/cu.usbmodem5D610967321`), and `GPIO 4` verification for Lesson 1.

## [0.1.0] - 2026-12-22

### Added
- Initialised independent local repository structure and `.gitignore` (protecting secrets, build artifacts, databases, and private captures).
- Added `.env.example` placeholder configuration for Phase 2+ networking.
- Added `README.md` with core research question, 6 sensing modalities (CO₂ excluded), 7-phase roadmap, privacy commitments, and detected macOS toolchain.
- Added `AGENTS.md` defining pre-change Git checks, electrical safety gates, anti-stale-build provenance banners, experimental integrity, privacy rules, and teaching discipline.
- Added `PROJECT_STATUS.md` handover document tracking Phase 1, Lesson 1 status as blocked pending hardware photo verification.
- Added `docs/hardware/hardware_inventory.md` recording owned hardware (all unverified) and provisional GPIO allocation.
