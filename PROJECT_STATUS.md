# PROJECT_STATUS.md

Last updated: `2026-12-23`

## Active Phase & Milestone

- **Phase**: Phase 1 — Embedded Systems Fundamentals
- **Lesson**: Lesson 1 — PIR Motion Detection
- **Status**: `Compilation Verified — Hardware Validation Pending` (user to wire, flash via `/dev/cu.usbmodem5D610967321`, verify boot banner, and run Experiments 1A–1D)

## Completed Milestones

- Independent Git repository initialised locally at `/Users/yinli/Desktop/tillyes-home-guardian` on branch `main` (no remote configured; no push performed).
- macOS embedded toolchain audited:
  - `arduino-cli` `1.5.1` (`/opt/homebrew/bin/arduino-cli`)
  - `esp32:esp32` core `3.3.12` (includes `esp32:esp32:esp32s3` with `FlashSize=16M`, `PSRAM=opi`, `USBMode=hwcdc`, `CDCOnBoot=default|cdc`)
  - Python `3.14.7` (`/opt/homebrew/bin/python3`)
  - Git `2.39.5`
  - No Arduino IDE app in `/Applications/Arduino*`; `pio` not installed.
- Engineering guardrails ([AGENTS.md](AGENTS.md)), project overview ([README.md](README.md)), changelog ([CHANGELOG.md](CHANGELOG.md)), environment template ([.env.example](.env.example)), and hardware inventory ([docs/hardware/hardware_inventory.md](docs/hardware/hardware_inventory.md)) created.
- Hardware photos inspected (`2026-12-23`): `YD-ESP32-S3` (`ESP32-S3-N16R8`) `IN-OUT` jumper bridged & visually inspected, macOS `COM` port detected at `/dev/cu.usbmodem5D610967321`, and `HC-SR501` PIR verified (`BISS0001` + 3.3V LDO, dome-lifted `VCC`/`OUT`/`GND`, jumper on `L`).
- Lesson 1 deliverables created: [01_pir.ino](firmware/experiments/01_pir/01_pir.ino) (`0.1.0`, **Compilation Verified**: 284,795 bytes flash / 21%, 22,460 bytes RAM / 6%), [01_pir_wiring.md](docs/wiring/01_pir_wiring.md), and [01_pir_motion.md](docs/lessons/01_pir_motion.md).

## Current Hardware Verification Status

| Hardware | Qty | Verification Status |
| --- | --- | --- |
| ESP32-S3 N16R8 development board | 2 | **Verified** (`YD-ESP32-S3`, `IN-OUT` bridged & inspected, `COM` port `/dev/cu.usbmodem5D610967321`) |
| Freenove ESP32-S3 WROOM CAM | 1 | **Verified** (`ESPRESSIF ESP32-S3-WROOM-1`, `DC-03 08-V1`, reserved for Phase 4) |
| Feather V2 | 1 | **Verified** (`Adafruit Feather ESP32 V2`, `ESP32-PICO-MINI-02`, headers unsoldered) |
| HC-SR04 ultrasonic sensor | 1 | **Partially verified** (`2021` multi-mode, `0 0 = GPIO` mode; IC/Echo voltage check pending Lesson 2) |
| PIR infrared sensor | 1 | **Verified** (`HC-SR501`, `BISS0001` + 3.3V LDO, `VCC`/`OUT`/`GND` confirmed, jumper on `L`) |
| GY-302 BH1750 | 1 | **Back verified** (`V322`, unsoldered header; front ICs pending Lesson 4) |
| Microphone sensor module | 1 | **Partially verified** (red 4-pin `DO`/`+`/`G`/`AO`, likely `KY-037`; verify `U1` before Lesson 3) |
| LDR-MH light sensor | Available | Unverified — awaiting photo |
| Arduino Uno | 1 | Unverified — awaiting photo |

## Validated Wiring

- **Lesson 1 (`YD-ESP32-S3` N16R8 ↔ `HC-SR501` PIR)** — electrically verified, awaiting physical assembly & test:
  - `5Vin` → `VCC` (red glass diode side)
  - `GPIO 4` → `OUT` (middle pin, 3.3V logic)
  - `GND` → `GND` (top electrolytic capacitor side)
  - Full guide: [docs/wiring/01_pir_wiring.md](docs/wiring/01_pir_wiring.md)

## Firmware Versions

| Sketch | Version | FQBN | Status |
| --- | --- | --- | --- |
| `firmware/experiments/01_pir/01_pir.ino` | `0.1.0` | `esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default` | **Compilation Verified** (284,795 B flash / 22,460 B RAM); **Hardware Validation Pending** |

## Experiments Completed

- None yet (Lesson 1 Experiments 1A–1D queued in [docs/lessons/01_pir_motion.md](docs/lessons/01_pir_motion.md)).

## Known Limitations & Open Questions

- Digital multimeter ordered online (arriving in a few days) — needed before Lesson 2 (`HC-SR04` `Echo` voltage verification).
- `YD-ESP32-S3` `IN-OUT` jumper is bridged: **never connect external 5V to `5Vin` while USB is connected**.
- Ultrasonic IC markings (`U1`–`U3`), microphone `U1` IC, and `GY-302` front ICs remain to be verified before Lessons 2–4; `GY-302` and `Feather V2` headers are unsoldered.
- Lesson 1 pot directions (`Tx`/`Sx`) should be confirmed empirically via `active_for_ms` in Experiment 1D.
- `LDR-MH` and `Arduino Uno` photos not yet captured.

## Immediate Next Steps

1. User wires `YD-ESP32-S3` ↔ `HC-SR501` (with USB unplugged) per [docs/wiring/01_pir_wiring.md](docs/wiring/01_pir_wiring.md).
2. Compile with repo commit SHA, upload to `/dev/cu.usbmodem5D610967321`, and verify the boot provenance banner in Serial Monitor (`115200` baud).
3. Run Experiments 1A–1D and log genuine hardware Serial outputs in [docs/lessons/01_pir_motion.md](docs/lessons/01_pir_motion.md).
4. Complete the `0.1.1` independent exercise (`totalActiveMs` / `longestActiveMs`), then advance to Lesson 2 (`HC-SR04`).
