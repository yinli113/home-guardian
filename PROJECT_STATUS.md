# PROJECT_STATUS.md

Last updated: `2026-12-30`

## Active Phase & Milestone

- **Phase**: **Phase 4 — Event-Triggered Local Vision (`Freenove ESP32-S3 WROOM CAM` + Local Apple Silicon MPS YOLO) — HARDWARE-VALIDATED**
- **Lesson**: Phase 4 complete end-to-end (`sensor01` MQTT triggers → `vision/yolo_worker.py` → `cam01` LAN `/capture` → Apple Silicon MPS `yolo11n.pt` → `home/livingroom/cam01/vision` → DuckDB `silver.vision_detections` & `'cam_yolo'`-enriched `gold.occupancy_sessions` / `gold.zone_transitions` + Streamlit Tab 5), ready for **Phase 5 (Multi-Link Wireless Wi-Fi CSI Room Map)**
- **Status**: `Session Wrapped Cleanly (2026-12-30)` (Mosquitto, Bronze ingestor, YOLO vision worker, and Streamlit daemons all stopped cleanly; `database/home_guardian.duckdb` rebuilt at `7,150` Bronze rows / `49` live vision detections / `0` malformed; `12/12` repo unit tests passing)

## Completed Milestones

- **Phase 4 — Event-Triggered Vision (`Freenove ESP32-S3 WROOM CAM` + Local Apple Silicon MPS YOLO): HARDWARE-VALIDATED (`2026-12-30`):**
  - **Silicon & Hardware Discovery (`esptool v5.3.1 flash-id` on `/dev/cu.usbmodem5D2F0830241`):**
    - Verified `ESP32-S3 (QFN56) rev v0.2`, MAC `7c:0c:5f:4e:c4:84`, **`8 MB` Quad Flash** (`0x20/0x4017` — **`N8R8`**, *not* `N16R8` like Board #1!), **`8 MB` Embedded OPI PSRAM (`AP_3v3`)**, WCH CH343 USB-UART bridge.
    - Verified FQBN: `esp32:esp32:esp32s3:FlashSize=8M,PartitionScheme=default_8MB,PSRAM=opi,CDCOnBoot=default`.
    - Verified `DC-03 08-V1` camera module is **GalaxyCore `GC0308` (`PID=0x009b`)** on `CAMERA_MODEL_ESP32S3_EYE` pins (`SIOD=4, SIOC=5, XCLK=15, PCLK=13, VSYNC=6, HREF=7, Y2..Y9=11,9,8,10,12,18,17,16`), outputting native `640×480` VGA `RGB565` (no hardware JPEG encoder → automatic fallback to software `frame2jpg(quality=80)` in PSRAM).
  - **Local-LAN-Only Snapshot Firmware ([09_cam_snapshot.ino](firmware/experiments/09_cam_snapshot/09_cam_snapshot.ino) `v0.1.1`):**
    - Flashed & hardware-validated (`GIT_SHA: 9442402-dirty`, `BUILT: Dec 30 2026 11:05:31`, LAN IP `192.168.0.179`, RSSI `-36 dBm`, UTC NTP synced).
    - Privacy-first design: single on-demand JPEG `GET /capture` + JSON `GET /health` on local LAN only (zero continuous video stream, zero SD recording, onboard blue LED `GPIO 2` lights briefly *only* during active capture, retained QoS-1 MQTT LWT on `home/livingroom/cam01/status`).
  - **Event-Triggered Local YOLO Worker ([vision/yolo_worker.py](vision/yolo_worker.py)):**
    - Installed native Python `3.14` Apple Silicon wheels (`torch 2.16.0`, `torchvision 0.29.2`, `ultralytics 8.4.265`; `yolo11n.pt` cached locally in gitignored `vision/models/`).
    - Auto-discovers `cam01` LAN URL from retained `home/livingroom/cam01/status`, enforces LAN-only URLs, runs 100% in-memory JPEG inference on Apple Silicon **MPS** (`15.4–33.5 ms` warm inference after 1-frame startup warm-up, `~276 ms` ESP32-S3 capture + SW JPEG encode, `~388–555 ms` median end-to-end), discards raw pixels immediately, and publishes lightweight structured JSON (`person_detected`, `person_count`, `max_person_conf`, `detected_classes`, normalized `(cx, cy, w, h)` centroids, latencies) to `home/livingroom/cam01/vision`.
    - Added `--rotate {0,90,180,270}` in-RAM orientation correction after diagnosing 90° sideways `GC0308` output when standing the Freenove PCB vertically (`--rotate 270`).
  - **Medallion & Streamlit Phase 4 Upgrade ([data_pipeline/transform.sql](data_pipeline/transform.sql), [dashboard/phase3_streamlit.py](dashboard/phase3_streamlit.py)):**
    - Added `silver.vision_detections` & `gold.vision_trigger_accuracy`, enriched `gold.occupancy_sessions` (`[-2s, +10s]`) and `gold.zone_transitions` (`[-2s, +10s]`) with `'cam_yolo'` in `evidence_sources` and vision confirmation columns, and added Streamlit **Tab 5 (`5. Vision Verification (YOLO)`)** + multi-node Tab 4 LWT health.
  - **Dual-Board Hardware Validation (`sensor01` + `cam01` → DuckDB Medallion):**
    - Collected `49` live event-triggered snapshots across all 3 trigger classes (`35` `PIR_MOTION_START`, `11` `LIGHT_CHANGE`, `3` `ULTRASONIC_STEP`); verified `bronze.mqtt_raw` = `7,150` (`0` malformed), `silver.vision_detections` = `49`, and live 4-modality Gold corroboration in `gold.occupancy_sessions` (`evidence_sources = ['pir', 'ultrasonic', 'lux', 'cam_yolo']`, Sessions `#24` & `#32`) and `gold.zone_transitions` (`['pir', 'ultrasonic', 'cam_yolo']`, Transition `#602`).
    - **Real hardware findings documented:** `GC0308`'s narrow ~55–60° FoV vs. `HC-SR501` PIR's ~110° cone (plus waist-level close-up framing hiding head/shoulders and 90° vertical PCB orientation before `--rotate 270`) produced low desk-level confirmation rates (`2/49` across tests) and 1 low-res false object class (`'bicycle'`, safely isolated from `person_detected`). Recommends elevated corner mounting (~1.5–2.0 m looking down) for full-body framing in production.
    - All **12/12** repository unit tests pass ([test_serial_monitor.py](tests/test_serial_monitor.py) + [test_medallion_pipeline.py](tests/test_medallion_pipeline.py) + [test_vision_worker.py](tests/test_vision_worker.py)).

- **Phase 3 — Local Data Engineering (DuckDB Bronze/Silver/Gold + Streamlit): HARDWARE-VALIDATED (`2026-12-28`):**
  - Created local Python virtual environment (`.venv`, gitignored) and reproducible [requirements.txt](requirements.txt) (`duckdb`, `paho-mqtt`, `streamlit`, `pandas`, `plotly`).
  - Built 100% local-first DuckDB Medallion pipeline in `database/home_guardian.duckdb` (gitignored):
    - [data_pipeline/schema.sql](data_pipeline/schema.sql): immutable `bronze.mqtt_raw` table with deterministic SHA-256 `ingest_id` PK for idempotent backfills.
    - [data_pipeline/transform.sql](data_pipeline/transform.sql): reproducible Silver & Gold SQL (`silver.malformed_raw`, `silver.device_status`, `silver.sensor_readings`, `gold.activity_1m`, `gold.occupancy_sessions`, `gold.zone_transitions`, `gold.false_alarm_breakdown`, `gold.device_health_hourly`), keyed multi-node on `(location, device_id, event_ts)` for seamless Phase 4 (CAM) & Phase 5 (multi-link CSI) upgrades.
    - **Step-aware + cross-modal ultrasonic filter in Silver:** Uses 1 Hz telemetry neighbors + `±2 s` PIR corroboration to separate uncorroborated single-sample glitches (`SPIKE_FILTERED`), PIR-corroborated brief pass-throughs (`FAST_CROSSING`), and real rapid exits/entries (`STEP_DEPART` / `STEP_ENTER`, avoiding naive slew-rate ratchet deadlock).
    - [data_pipeline/bronze_ingestor.py](data_pipeline/bronze_ingestor.py): dual-mode idempotent JSONL backfill + live `paho-mqtt` subscriber with short-lived batched commits (`3 s` flush, `15 s` Silver/Gold auto-rebuild) so Streamlit reads concurrently with zero DuckDB file-lock contention.
    - [data_pipeline/build_medallion.py](data_pipeline/build_medallion.py): standalone reproducible CLI builder with quality-metrics reporting.
    - [dashboard/phase3_streamlit.py](dashboard/phase3_streamlit.py): 4-tab local Streamlit analytics dashboard (`http://127.0.0.1:8501/`) answering occupancy, spatial zone transitions, false-alarm & ultrasonic filter audit, and hourly device/LWT health.
    - [tests/test_medallion_pipeline.py](tests/test_medallion_pipeline.py): automated `unittest` coverage (5/5 repo unit tests passing).
  - Backfilled 4,588 real Phase 2 MQTT packets (`mqtt_session_2026-12-28T04-02-13-208Z.jsonl`) and validated live `v0.1.1` ingestion into `database/home_guardian.duckdb`: isolated 2,346 stuck-`sound_do` false alarms vs. 12 real analog claps, filtered 81 uncorroborated ultrasonic spikes while preserving 428 real step transitions and 51 PIR-corroborated fast crossings.

- **Phase 2 Completion — LWT Unplug Test & `07_multisensor_mqtt` `v0.1.1` Acoustic Fix: HARDWARE-VALIDATED (`2026-12-28`):**
  - **LWT unplug test verified:** Abrupt USB power disconnect triggered Mosquitto broker timeout and retained `"status":"offline"` LWT publish after **23 s** (`1798430766` → `1798430789`, matching MQTT 3.1.1 `1.5 × 15 s keepAlive = 22.5 s`).
  - **Acoustic diagnosis & `v0.1.1` fix:** Diagnosed missed single claps in `v0.1.0` as 90% cooldown lockout (from stuck `sound_do=true` spam every `500 ms`) + 95% telemetry peak loss (`50 ms` window vs. `1000 ms` publish). Upgraded [07_multisensor_mqtt.ino](firmware/experiments/07_multisensor_mqtt/07_multisensor_mqtt.ino) to `v0.1.1` (`GIT_SHA: f285417-dirty`, `BUILT: Dec 28 2026 15:21:17`) with 1-second analog peak-hold (`telemetrySoundPeakP2p`) and analog-only `SOUND_EVENT` trigger (`SOUND_EVENT_P2P_THRESH = 80`, calibrated from real quiet-room `p50=5, p95=10, p99=34`). Boot provenance verified over Serial and single-clap instant spike verified live on Board #1.
  - **CSI video review (`csi energy 2.mov`):** Documented Silver filtering requirements for Phase 5 (adaptive quiet baseline separating `instant_delta` vs. `static_delta`, rolling median + hysteresis, unclipped robust z-scores, and `CSI × RSSI` geometry tagging distinguishing off-axis multipath from direct-LOS crossings).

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
| Freenove ESP32-S3 WROOM CAM | 1 | **Hardware-Validated** (`ESP32-S3-WROOM-1 N8R8`, 8 MB Flash + 8 MB OPI PSRAM, MAC `7c:0c:5f:4e:c4:84`, `GC0308` PID `0x009b` VGA RGB565 + SW JPEG, `UART` CH343 `/dev/cu.usbmodem5D2F0830241`, FQBN `esp32:esp32:esp32s3:FlashSize=8M,PartitionScheme=default_8MB,PSRAM=opi,CDCOnBoot=default`) |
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
| `firmware/experiments/07_multisensor_mqtt/07_multisensor_mqtt.ino` | `0.1.1` | `esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default` | **Hardware-Validated** (`f285417-dirty`: live MQTT telemetry/event/status on `192.168.0.24:1883`, LWT unplug verified at 23 s, 1 s analog peak-hold + `AO >= 80` single-clap validated, zero `sound_do` spam) |
| `firmware/experiments/08_wifi_csi_probe/08_wifi_csi_probe.ino` | `0.1.0` | `esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default` | **Hardware-Validated** (`326772d-dirty`: live 52-subcarrier LLTF CSI on `ch=1`, `rssi=-27 dBm`, `nf=-97 dBm`, `fwi=0`, streaming to `:8768`) |
| `firmware/experiments/09_cam_snapshot/09_cam_snapshot.ino` | `0.1.1` | `esp32:esp32:esp32s3:FlashSize=8M,PartitionScheme=default_8MB,PSRAM=opi,CDCOnBoot=default` | **Hardware-Validated** (`9442402-dirty`: `GC0308` PID `0x009b` `RGB565_SW_JPEG` VGA in OPI PSRAM, LAN `/health` + `/capture` on `192.168.0.179`, `GPIO 2` privacy LED, retained MQTT LWT on `home/livingroom/cam01/status`) |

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

1. Review and commit Phase 4 changes locally (never pushing without explicit approval).
2. Begin **Phase 5 — Multi-Node Wireless Wi-Fi CSI Room Map** using the 2nd `YD-ESP32-S3` N16R8 + `Adafruit Feather ESP32 V2` (plus Board #1 `sensor01`) to stream multi-link 52-subcarrier CSI over MQTT into DuckDB with Silver adaptive quiet-baseline filtering (`instant_delta` vs `static_delta`, rolling median + hysteresis, `CSI × RSSI` geometry tagging) and live 2D Fresnel-zone movement visualization.
3. Optional Phase 4 enhancement during Phase 5/7 data collection: mount `cam01` elevated (~1.5–2.0 m looking down across the room with `--rotate 270` if vertical) and optionally enable `yolo11n-pose.pt` to generate automated person/posture ground-truth labels for camera-free CSI ML training.
