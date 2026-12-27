# PROJECT_STATUS.md

Last updated: `2026-12-27`

## Active Phase & Milestone

- **Phase**: Phase 2 Complete (Live MQTT + Wi-Fi CSI Preview Hardware-Validated) → Transitioning to **Phase 3 — Local Data Engineering (DuckDB Bronze/Silver/Gold + Streamlit)**
- **Lesson**: Next Session — Re-flash `07_multisensor_mqtt`, tune mic pot + quick LWT unplug check, then begin Phase 3 DuckDB Bronze ingestion
- **Status**: `Session Wrapped Cleanly (2026-12-27)` (ESP32-S3 unplugged; Mosquitto & dashboard servers stopped; `08_wifi_csi_probe` currently on Board #1 flash — re-flash `07_multisensor_mqtt` at start of next session)

## Completed Milestones

- **Phase 5 Preview — Wi-Fi CSI Probe (`08_wifi_csi_probe` `v0.1.0`): HARDWARE-VALIDATED (`2026-12-27`):**
  - Confirmed `CONFIG_ESP_WIFI_CSI_ENABLED=1` natively enabled in `esp32:esp32` `3.3.12`.
  - Flashed and **hardware-validated** [08_wifi_csi_probe.ino](firmware/experiments/08_wifi_csi_probe/08_wifi_csi_probe.ino) (`v0.1.0`, `GIT_SHA: 326772d-dirty`) streaming live AGC-normalized **52-subcarrier LLTF CSI** frames (`ch=1`, `rssi=-27 dBm`, `nf=-97 dBm`, `fwi=0`, ~14–20 Hz via 30 Hz Mac UDP probe) alongside `PIR` (`GPIO 4`).
  - Built and launched live CSI Explorer ([csi_monitor_server.py](dashboard/csi_monitor_server.py) + [csi_monitor.html](dashboard/csi_monitor.html)) on `http://127.0.0.1:8768/` with 52-subcarrier spectrum, scrolling waterfall heatmap, CSI-vs-RSSI-vs-PIR comparison chart, Pause/Resume, and Quiet Baseline recalibration.
  - **Real hardware observation (Fresnel Zone effect):** Crossing directly between the Wi-Fi router and the ESP32-S3 produced heavy red ripples across the 52-subcarrier waterfall alongside simultaneous CSI Motion Energy + RSSI movement (direct-path shadowing + multipath diffraction), whereas off-axis motion produced far smaller changes. Confirms why Phase 5 should place TX and RX across a doorway/corridor using the 2nd ESP32-S3.

- **Phase 2, Lesson 3 — Multisensor over MQTT + NTP + RSSI: HARDWARE-VALIDATED (`2026-12-27`):**
  - Flashed and **hardware-validated** [07_multisensor_mqtt.ino](firmware/experiments/07_multisensor_mqtt/07_multisensor_mqtt.ino) (`v0.1.0`, `GIT_SHA: 326772d-dirty`) on `/dev/cu.usbmodem5D610967321`.
  - Verified live wireless MQTT delivery on `192.168.0.24:1883`:
    - Retained birth message on `home/livingroom/sensor01/status` (`"status":"online"`, IP `192.168.0.170`, RSSI `-32 dBm`).
    - 1 Hz JSON `v1.1` telemetry on `home/livingroom/sensor01/telemetry` (`STATE: MONITORING`, `ntp_synced: true`, `utc_iso8601: "2026-12-27T09:24:53Z"`, `distance_cm: 208.3`, `light_lux: 115.0–121.7`, `sound_level_raw: 4–5`, `rssi_dbm: -33`, `ultrasonic_ok: true`, `bh1750_ok: true`).
    - Live event stream on `home/livingroom/sensor01/event`.
  - **Real hardware finding:** `sound_do` stayed `true` while `sound_level_raw` was `4–5`, causing repeated `SOUND_EVENT` packets every `500 ms` — needs the blue trimmer pot on the `KY-037`/`KY-038` rotated slightly until the trigger LED turns off in quiet air.

- **Phase 2, Lesson 2 — Local Mosquitto MQTT Broker: COMPLETE (`2026-12-27`):**
  - Installed `mosquitto` `2.1.2_2` via Homebrew and `PubSubClient` `2.8.0` via `arduino-cli`.
  - Created local-first broker config [mqtt/mosquitto.conf](mqtt/mosquitto.conf) (`listener 1883 0.0.0.0`, `persistence false`, verbose stderr logging).
  - Verified live LAN pub/sub and retained message delivery on Mac LAN IP `192.168.0.24:1883` (`home/livingroom/sensor01/status`).

- **Phase 2, Lesson 1 — Wi-Fi Station + RSSI + NTP Sync: COMPLETE (Hardware-Validated, `2026-12-27`):**
  - Flashed and **hardware-validated** [06_wifi_ntp.ino](firmware/experiments/06_wifi_ntp/06_wifi_ntp.ino) (`v0.1.0`, `GIT_SHA: 326772d-dirty`, `BUILT: Dec 27 2026 16:31:32`) on `/dev/cu.usbmodem5D610967321`.
  - Confirmed `.gitignore`-protected `secrets.h` workflow (`secrets.h.example` tracked; real credentials never enter Git).
  - Observed real router initial `Association refused` recovery via non-blocking 10 s reconnect loop (`t=11.1 s` retry → connected at `t=13.2 s`, IP `192.168.0.170`, RSSI `-31` to `-34 dBm`).
  - Verified live UTC NTP sync transition (`epoch_s: 28` → `ntp_synced: true`, `utc_iso8601: "2026-12-27T09:12:27Z"`, matching wall clock to the second).
  - Verified `mic_adc1_raw` on `GPIO 10` (`ADC1_CH9`) stayed steady (`283–286`) with Wi-Fi active and `free_heap` stable at `272,956 B`.

- **Phase 1 — Embedded Systems Fundamentals: COMPLETE (Hardware-Validated, `2026-12-27`):**
  - Integrated all 4 physical sensors (`HC-SR501` PIR, `HC-SR04 / RCWL-9603D` ultrasonic, `KY-037`/`KY-038` microphone, `GY-302` BH1750 light sensor) on a single `YD-ESP32-S3` N16R8 board using a new breadboard (replaced previous breadboard that had a dead `+` rail clip).
  - Flashed and **hardware-validated** [05_multisensor.ino](firmware/experiments/05_multisensor/05_multisensor.ino) (`v0.1.2`) with non-blocking `millis()` scheduling, `CHANGE` hardware interrupt on PIR, 5-sample ultrasonic median filter, 50 ms acoustic peak-to-peak window, BH1750 auto-recovery, and Phase-2-ready JSON telemetry + event packets (`STATE: MONITORING`).
  - Added voltmeter/bus wiring diagnostic sketch [00_diagnostics.ino](firmware/experiments/00_diagnostics/00_diagnostics.ino) (`v0.1.0`).
  - Built and validated the live multisensor monitor dashboard ([lesson5_monitor.html](dashboard/lesson5_monitor.html) + stdlib SSE bridge [lesson5_monitor_server.py](dashboard/lesson5_monitor_server.py)) on `http://127.0.0.1:8765/` with wall-clock `HH:MM:SS` chart timestamps, hover crosshair, and `received_at` JSONL logging.
  - Added interactive breadboard wiring diagram [05_multisensor_breadboard.html](docs/wiring/05_multisensor_breadboard.html).
- **Earlier Foundation Milestones (`2026-12-22` – `2026-12-24`):**
  - Independent Git repository initialised locally at `/Users/yinli/Desktop/tillyes-home-guardian` on branch `main` (no remote configured; no push performed).
  - macOS embedded toolchain audited: `arduino-cli` `1.5.1`, `esp32:esp32` core `3.3.12`, Python `3.14.7`, Git `2.39.5`, Homebrew `/opt/homebrew/bin/brew`.
  - Engineering guardrails ([AGENTS.md](AGENTS.md)), project overview ([README.md](README.md)), changelog ([CHANGELOG.md](CHANGELOG.md)), environment template ([.env.example](.env.example)), hardware inventory ([docs/hardware/hardware_inventory.md](docs/hardware/hardware_inventory.md)), Lesson 1 docs/firmware (`01_pir` `v0.1.0`), and initial serial monitor ([serial_monitor.py](dashboard/serial_monitor.py) + [test_serial_monitor.py](tests/test_serial_monitor.py)) created.
  - Target ESP32-S3 chip verified: `ESP32-S3 (QFN56) rev v0.2`, `8 MB PSRAM (AP_3v3)`, MAC `ec:d6:1b:24:27:24`, `COM`/`UART` port `/dev/cu.usbmodem5D610967321`.

## Current Hardware Verification Status

| Hardware | Qty | Verification Status |
| --- | --- | --- |
| ESP32-S3 N16R8 development board | 2 | **Hardware-Validated** (`YD-ESP32-S3`, `IN-OUT` bridged, `COM`/`UART` port `/dev/cu.usbmodem5D610967321`, FQBN `esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default`) |
| PIR infrared sensor (`HC-SR501`) | 1 | **Hardware-Validated** (`BISS0001` + 3.3V LDO, `VCC → 5V`, `OUT → GPIO 4`, `GND → - rail`) |
| Ultrasonic sensor (`HC-SR04 / RCWL-9603D`) | 1 | **Hardware-Validated** (`M1=0 M2=0` GPIO mode, 3.3V-capable — `Vcc → 3.3V + rail`, no voltage divider needed, `Trig → GPIO 5`, `Echo → GPIO 6`) |
| GY-302 BH1750 light sensor | 1 | **Hardware-Validated** (I²C `0x23`, `VCC → 3.3V + rail`, `SDA → GPIO 8`, `SCL → GPIO 9`, `ADDR → NC`) |
| Microphone sensor module (`KY-037`/`KY-038`) | 1 | **Hardware-Validated** (`+ → 3.3V + rail`, `AO → GPIO 10` (`ADC1_CH9`, Wi-Fi safe), `DO → GPIO 7`) |
| Feather V2 | 1 | **Verified from photo** (`Adafruit Feather ESP32 V2`, `ESP32-PICO-MINI-02`, with STEMMA QT I²C cable; headers unsoldered) |
| Freenove ESP32-S3 WROOM CAM | 1 | **Verified** (`ESPRESSIF ESP32-S3-WROOM-1`, `DC-03 08-V1`, reserved for Phase 4) |
| LDR-MH light sensor | Available | Unverified — awaiting photo (optional alternative) |
| Arduino Uno | 1 | Unverified — awaiting photo (optional) |

## Validated Wiring (`YD-ESP32-S3` N16R8 — Top-Row Breadboard Layout)

- **Power Rails (new breadboard, verified):**
  - `+` rail: `3.3V` from ESP32-S3 `3V3` pin (feeds Ultrasonic `Vcc`, BH1750 `VCC`, Microphone `+`)
  - `-` rail: `GND` from ESP32-S3 `GND` pin (common ground for all 4 sensors)
  - Direct `5V` wire: `5Vin` → PIR `VCC` (separate from the 3.3V `+` rail; never connect external 5V to `5Vin` while USB is plugged in)
- **Verified Signal Pinout:**
  - **PIR (`HC-SR501`):** `OUT → GPIO 4` (`CHANGE` interrupt)
  - **Ultrasonic (`HC-SR04 / RCWL-9603D`, `M1=0 M2=0`):** `Trig → GPIO 5`, `Echo → GPIO 6` (3.3V supply & logic, no divider needed)
  - **BH1750 (`GY-302`, I²C `0x23`):** `SDA → GPIO 8`, `SCL → GPIO 9`, `ADDR → NC`
  - **Microphone (`KY-037`/`KY-038`):** `AO → GPIO 10` (`ADC1_CH9` — relocated from `GPIO 1` because the bottom row is blocked on the single breadboard; **100% Wi-Fi safe for Phase 2**), `DO → GPIO 7`
- **Diagram:** [docs/wiring/05_multisensor_breadboard.html](docs/wiring/05_multisensor_breadboard.html)

## Firmware Versions

| Sketch | Version | FQBN | Status |
| --- | --- | --- | --- |
| `firmware/experiments/01_pir/01_pir.ino` | `0.1.0` | `esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default` | Flashed & boot-verified (`b8b9aa3`) |
| `firmware/experiments/00_diagnostics/00_diagnostics.ino` | `0.1.0` | `esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default` | Hardware-validated diagnostic sketch (identified dead `+` rail on previous breadboard) |
| `firmware/experiments/05_multisensor/05_multisensor.ino` | `0.1.2` | `esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default` | **Hardware-Validated** (`STATE: MONITORING`, all 4 sensors streaming live simultaneously) |
| `firmware/experiments/06_wifi_ntp/06_wifi_ntp.ino` | `0.1.0` | `esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default` | **Hardware-Validated** (`326772d-dirty`: Wi-Fi `192.168.0.170`, RSSI `-31` to `-34 dBm`, UTC NTP synced, `GPIO 10` ADC1 steady) |
| `firmware/experiments/07_multisensor_mqtt/07_multisensor_mqtt.ino` | `0.1.0` | `esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default` | **Hardware-Validated** (`326772d-dirty`: live wireless MQTT telemetry/event/status on `192.168.0.24:1883`, `STATE: MONITORING`, UTC NTP synced, RSSI `-33 dBm`; LWT unplug test pending) |
| `firmware/experiments/08_wifi_csi_probe/08_wifi_csi_probe.ino` | `0.1.0` | `esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default` | **Hardware-Validated** (`326772d-dirty`: live 52-subcarrier LLTF CSI on `ch=1`, `rssi=-27 dBm`, `nf=-97 dBm`, `fwi=0`, streaming to `:8768`) |

## Real Hardware Observations Recorded (Phase 1)

- **PIR (`HC-SR501`):** Most sensitive to movement; binary output only (blind to stationary people).
- **Ultrasonic (`HC-SR04 / RCWL-9603D`):** Tracks distance cleanly at steady angles, but jumps high on fast or angled motion (candidate for Phase 3 slew-rate / jump filtering in the Silver layer).
- **Ambient Light (`GY-302` BH1750):** Rock-steady baseline lux; responds cleanly to shadows and room light toggles.
- **Microphone (`KY-037`/`KY-038`):** Low sensitivity without AGC; needs a lower `SOUND_EVENT_P2P_THRESH` tuned to the quiet room baseline (currently `200`).
- **Breadboard Failure Diagnosed:** Previous breadboard had a dead `+` rail clip (diagnosed with `00_diagnostics.ino`); swapping to a new breadboard resolved power delivery to all 3.3V sensors.

## Known Limitations & Phase 2 Prerequisites

- **FQBN invariant:** Always keep `CDCOnBoot=default` (never `cdc`) when flashing via the `COM`/`UART` USB-C port (`/dev/cu.usbmodem5D610967321`).
- **Phase 2 Toolchain Status (verified `2026-12-27`):**
  - `mosquitto` `2.1.2_2` installed via Homebrew (`/opt/homebrew/opt/mosquitto/sbin/mosquitto`), local LAN config at [mqtt/mosquitto.conf](mqtt/mosquitto.conf), Mac LAN IP `192.168.0.24:1883`.
  - `PubSubClient` `2.8.0` installed via `arduino-cli`.
  - Gitignored `secrets.h` created for `06_wifi_ntp`; copy/extend for `07_multisensor_mqtt` (`WIFI_SSID`, `WIFI_PASSWORD`, `MQTT_BROKER_HOST="192.168.0.24"`).
- **Local-First Scope:** All Phase 2 networking runs on the local LAN (ESP32-S3 → local Mac Mosquitto broker on port `1883`); no cloud services or Databricks required.
- **Pending Future Tuning:** Tune `SOUND_EVENT_P2P_THRESH` from quiet-room baseline and add ultrasonic jump/slew-rate filtering in Phase 3.

## Immediate Next Steps (Next Session)

1. Plug Board #1 back into the `COM`/`UART` port (`/dev/cu.usbmodem5D610967321`) and re-flash [07_multisensor_mqtt.ino](firmware/experiments/07_multisensor_mqtt/07_multisensor_mqtt.ino) (`v0.1.0`) over the temporary `08_wifi_csi_probe` sketch.
2. Start Mosquitto (`/opt/homebrew/opt/mosquitto/sbin/mosquitto -c mqtt/mosquitto.conf -v`), adjust the `KY-037`/`KY-038` blue trimmer pot until `sound_do` sits `LOW` in quiet air, and run the 25 s LWT unplug verification test on `http://127.0.0.1:8767/`.
3. Begin **Phase 3 — Local Data Engineering**: write a Python MQTT-to-DuckDB Bronze ingestor, build Silver cleaning/slew-rate ultrasonic filtering & Gold activity views, and launch a local Streamlit analytics dashboard.
