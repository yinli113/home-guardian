# TillYes Home Guardian (`tillyes-home-guardian`)

A privacy-conscious, local-first, multimodal home monitoring prototype built incrementally with ESP32-S3 microcontrollers, physical sensors, Python data engineering, and machine learning.

## Core Research Question

> Can inexpensive, complementary sensors improve home activity detection under different environmental conditions while reducing dependence on continuous camera surveillance?

## Sensing Modalities

| Modality | Measurement | Notes |
| --- | --- | --- |
| Computer vision | Visual objects and human presence | Event-triggered; local processing on Mac initially (Phase 4) |
| Passive infrared (PIR) | Changes in thermal radiation | Hardware-validated (`HC-SR501`, `GPIO 4` ISR) |
| Ultrasonic | Distance and object movement | Hardware-validated (`HC-SR04 / RCWL-9603D` at 3.3V, `GPIO 5/6`) |
| Acoustic | Sound events | Hardware-validated (`KY-037`/`KY-038`, `GPIO 10` ADC1 / `GPIO 7` DO); no conversation recording |
| Ambient light | Changes in illumination | Hardware-validated (`GY-302` BH1750 I²C `0x23`, `GPIO 8/9`) |
| Wi-Fi CSI | Changes in wireless propagation | Experimental independent module (Phase 5) |

CO₂ sensing is explicitly excluded from this project.

## Development Roadmap

| Phase | Focus | Status |
| --- | --- | --- |
| **Phase 1** | Embedded systems fundamentals (PIR, ultrasonic, microphone, BH1750, integration) | **Completed (Hardware-Validated — `05_multisensor` `v0.1.2`)** |
| **Phase 2** | IoT networking (Wi-Fi, NTP, RSSI, local Mosquitto MQTT, JSON telemetry, LWT) | **Completed (Hardware-Validated — `07_multisensor_mqtt` `v0.1.1`, LWT 23 s verified)** |
| **Phase 3** | Local data engineering (Bronze/Silver/Gold medallion in DuckDB + Streamlit) | **Completed (Live-Validated — `database/home_guardian.duckdb` + `:8501`)** |
| Phase 4 | Camera integration (Freenove ESP32-S3 WROOM CAM, local YOLO) | Planned |
| Phase 5 | Wi-Fi CSI sensing (independent experimental module) | Planned |
| Phase 6 | Sensor fusion (transparent rule-based baseline first) | Planned |
| Phase 7 | Machine learning & ablation studies (leakage-free session splits) | Planned |

## Privacy & Safety Commitments

- **Local-first processing**: no cloud dependency required.
- **No conversation recording**: acoustic sensing measures sound events/energy levels, not voice recordings.
- **No public camera exposure**: ESP32 camera servers must never be exposed directly to the public internet.
- **Experimental prototype**: reliability must be independently demonstrated across rooms, sessions, and days before treating alerts as dependable.
- **Hardware-first electrical safety**: no wiring instructions are finalised until board variants, pinouts, supply voltages, and logic voltages are visually verified.

## macOS Toolchain

Detected on this machine:
- `arduino-cli` **1.5.1** (`/opt/homebrew/bin/arduino-cli`)
- `esp32:esp32` Arduino core **3.3.12** (includes `ESP32S3 Dev Module`, FQBN `esp32:esp32:esp32s3`)
- Python **3.14.7** (`/opt/homebrew/bin/python3`)
- Git **2.39.5**

## Key Repository Documents

- [AGENTS.md](AGENTS.md) — Executable engineering, electrical safety, provenance, and teaching guardrails.
- [PROJECT_STATUS.md](PROJECT_STATUS.md) — Handover state: active milestone, hardware verification status, validated wiring, and next steps.
- [CHANGELOG.md](CHANGELOG.md) — Notable changes across milestones.
- [docs/hardware/hardware_inventory.md](docs/hardware/hardware_inventory.md) — Owned hardware inventory, verification checklist, and provisional GPIO table.
