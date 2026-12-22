# PROJECT_STATUS.md

Last updated: `2026-12-22`

## Active Phase & Milestone

- **Phase**: Phase 1 — Embedded Systems Fundamentals
- **Lesson**: Lesson 1 — PIR Motion Detection
- **Status**: `Blocked on hardware photograph verification` (no final wiring instructions or Lesson 1 firmware issued yet)

## Completed Milestones

- Independent Git repository initialised locally at `/Users/yinli/.gemini/antigravity/scratch/tillyes-home-guardian` on branch `main` (no remote configured; no push performed).
- macOS embedded toolchain audited:
  - `arduino-cli` `1.5.1` (`/opt/homebrew/bin/arduino-cli`)
  - `esp32:esp32` core `3.3.12` (includes `esp32:esp32:esp32s3` with `FlashSize=16M`, `PSRAM=opi`, `USBMode=hwcdc`, `CDCOnBoot=default|cdc`)
  - Python `3.14.7` (`/opt/homebrew/bin/python3`)
  - Git `2.39.5`
  - No Arduino IDE app in `/Applications/Arduino*`; `pio` not installed.
- Engineering guardrails ([AGENTS.md](AGENTS.md)), project overview ([README.md](README.md)), changelog ([CHANGELOG.md](CHANGELOG.md)), environment template ([.env.example](.env.example)), and hardware inventory ([docs/hardware/hardware_inventory.md](docs/hardware/hardware_inventory.md)) created.

## Current Hardware Verification Status

| Hardware | Qty | Verification Status |
| --- | --- | --- |
| ESP32-S3 N16R8 development board | 2 | Unverified — awaiting photo |
| Freenove ESP32-S3 WROOM CAM | 1 | Unverified — awaiting photo |
| Feather V2 | 1 | Unverified — awaiting photo |
| HC-SR04 ultrasonic sensor | 1 | Unverified — awaiting photo (check extra communication markings) |
| PIR infrared sensor | 1 | Unverified — awaiting photo (verify HC-SR501 vs alternative) |
| GY-302 BH1750 | 1 | Unverified — awaiting photo |
| Microphone sensor module | 1 | Unverified — awaiting photo (verify KY-037 vs KY-038) |
| LDR-MH light sensor | Available | Unverified — awaiting photo |
| Arduino Uno | 1 | Unverified — awaiting photo |

## Validated Wiring

- None yet. Provisional GPIO assignments live in [docs/hardware/hardware_inventory.md](docs/hardware/hardware_inventory.md) and must not be wired until verified.

## Firmware Versions

- None yet (`firmware/experiments/01_pir/` queued after hardware photo verification).

## Experiments Completed

- None yet.

## Known Limitations & Open Questions

- Hardware photograph was not attached in the initial prompt.
- Exact ESP32-S3 N16R8 board variant, header silkscreen, and USB-C port labels (`UART` vs `USB`/`OTG`) require visual inspection.
- Exact PIR sensor model, `VCC`/`OUT`/`GND` pin order, onboard IC (`BISS0001` / 3.3V regulator), potentiometers, and trigger jumper (`H`/`L`) require visual inspection.
- Ultrasonic sensor extra communication markings require verification before Lesson 2.
- Microphone module (KY-037 vs KY-038) requires verification before Lesson 3.
- Feather V2 exact variant requires verification before future use.
- Confirm available prototyping accessories (breadboard, jumper wires, data-capable USB-C cable, multimeter).

## Immediate Next Steps

1. Inspect user's hardware photographs (ESP32-S3 N16R8 and PIR sensor).
2. Complete electrical safety checks (supply voltage, logic voltage, pin order, reserved/strapping pins, GPIO 4 confirmation, USB-C port identification).
3. Create `firmware/experiments/01_pir/` with verified wiring diagram, boot provenance banner (`FW_NAME`, `FW_VERSION`, `BUILD_GIT_SHA`, `BUILD_DATE`, `BUILD_TIME`, `FQBN`, GPIO mapping), and first-principles Lesson 1 walkthrough.
4. Compile (`arduino-cli compile`), upload, verify boot banner in Serial Monitor, and run the first physical PIR motion experiment.
