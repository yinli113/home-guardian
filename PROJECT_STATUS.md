# PROJECT_STATUS.md

Last updated: `2026-12-24`

## Active Phase & Milestone

- **Phase**: Phase 1 — Embedded Systems Fundamentals
- **Lesson**: Lesson 1 — PIR Motion Detection
- **Status**: `Boot & Warm-Up Verified — Troubleshooting PIR Motion Trigger` (`01_pir` `v0.1.0` flashed cleanly, live boot banner & 30 s warm-up verified, awaiting physical motion trigger diagnosis)

## Completed Milestones

- Independent Git repository initialised locally at `/Users/yinli/Desktop/tillyes-home-guardian` on branch `main` (no remote configured; no push performed).
- macOS embedded toolchain audited:
  - `arduino-cli` `1.5.1` (`/opt/homebrew/bin/arduino-cli`)
  - `esp32:esp32` core `3.3.12` (includes `esp32:esp32:esp32s3` with `FlashSize=16M`, `PSRAM=opi`, `USBMode=hwcdc`, `CDCOnBoot=default|cdc`)
  - Python `3.14.7` (`/opt/homebrew/bin/python3`; stdlib only — `pyserial`/`streamlit`/`flask`/`fastapi`/`duckdb`/`pandas` not yet installed)
  - Git `2.39.5`
  - No Arduino IDE app in `/Applications/Arduino*`; `pio` not installed.
- Engineering guardrails ([AGENTS.md](AGENTS.md)), project overview ([README.md](README.md)), changelog ([CHANGELOG.md](CHANGELOG.md)), environment template ([.env.example](.env.example)), and hardware inventory ([docs/hardware/hardware_inventory.md](docs/hardware/hardware_inventory.md)) created.
- Hardware photos inspected (`2026-12-23`): `YD-ESP32-S3` (`ESP32-S3-N16R8`) `IN-OUT` jumper bridged & visually inspected, macOS `COM` port detected at `/dev/cu.usbmodem5D610967321`, and `HC-SR501` PIR verified (`BISS0001` + 3.3V LDO, dome-lifted `VCC`/`OUT`/`GND`, jumper on `L`).
- Lesson 1 deliverables created: [01_pir.ino](firmware/experiments/01_pir/01_pir.ino) (`0.1.0`), [01_pir_wiring.md](docs/wiring/01_pir_wiring.md), and [01_pir_motion.md](docs/lessons/01_pir_motion.md).
- **`01_pir` `v0.1.0` flashed & boot-verified (`2026-12-24`):**
  - Target chip detected by `esptool`: `ESP32-S3 (QFN56) rev v0.2`, `8 MB PSRAM (AP_3v3)`, MAC `ec:d6:1b:24:27:24`.
  - Serial provenance banner matched: `FW_NAME: 01_pir`, `FW_VERSION: 0.1.0`, `GIT_SHA: b8b9aa3`, `BUILT: Dec 24 2026 11:17:06`, `PIR_PIN: GPIO 4 (INPUT)`, `INIT_STATE: LOW`.
  - **macOS UART finding:** `arduino-cli monitor` defaults (`dtr=on, rts=on`) produced `????` framing corruption on the `COM` port; passing `--config dtr=off --config rts=off` produced clean UART output with zero extra drivers.
  - **Experiment 1A (Warm-up) observed:** clean 30 s stabilisation (`t=506 ms` → `t=30506 ms`), 0 false triggers during warm-up.
- Zero-dependency local web monitor board added: [serial_monitor.py](dashboard/serial_monitor.py) (stdlib `http.server` + `termios`/`fcntl` `DTR=off, RTS=off` + SSE + `.jsonl` export) with unit tests in [test_serial_monitor.py](tests/test_serial_monitor.py).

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
| `firmware/experiments/01_pir/01_pir.ino` | `0.1.0` | `esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default` | **Flashed & Boot-Verified** (`b8b9aa3`, `Dec 24 2026 11:17:06`); physical PIR trigger diagnosis pending |

## Experiments Completed

- **Experiment 1A (Warm-up, `2026-12-24`):** Clean 30 s stabilisation (`t=506 ms` → `t=30506 ms`, `INIT_STATE: LOW`, 0 false edges).
- **Experiments 1B–1D:** Pending resolution of no-motion-trigger issue below.

## Known Limitations & Open Questions

- **Open issue (`2026-12-24`):** Waving a hand in front of the `HC-SR501` did not yet trigger a `RISING_EDGE` on `GPIO 4` (still `INIT_STATE: LOW`). Diagnose with: (1) photo of wired boards, (2) Fresnel dome + `Sx` pot check, (3) `3V3 → GPIO 4` sanity test.
- `YD-ESP32-S3` `COM` port (`/dev/cu.usbmodem5D610967321`) requires `dtr=off, rts=off` for clean UART output on macOS (built into [serial_monitor.py](dashboard/serial_monitor.py)).
- Digital multimeter ordered online (arriving in a few days) — needed before Lesson 2 (`HC-SR04` `Echo` voltage verification).
- `YD-ESP32-S3` `IN-OUT` jumper is bridged: **never connect external 5V to `5Vin` while USB is connected**.
- Ultrasonic IC markings (`U1`–`U3`), microphone `U1` IC, and `GY-302` front ICs remain to be verified before Lessons 2–4; `GY-302` and `Feather V2` headers are unsoldered.
- Lesson 1 pot directions (`Tx`/`Sx`) should be confirmed empirically via `active_for_ms` in Experiment 1D.
- `LDR-MH` and `Arduino Uno` photos not yet captured.

## Immediate Next Steps

1. Close `arduino-cli monitor` (`Ctrl+C`) and launch [serial_monitor.py](dashboard/serial_monitor.py) (`http://127.0.0.1:8765`).
2. Share a close-up photo of the wired `YD-ESP32-S3` ↔ `HC-SR501` connections, confirm dome/`Sx` pot, and run the safe `3V3 → GPIO 4` sanity check (never `5Vin`!).
3. Once motion edges trigger, run Experiments 1B–1D and log genuine hardware outputs in [docs/lessons/01_pir_motion.md](docs/lessons/01_pir_motion.md).
4. Complete the `0.1.1` independent exercise (`totalActiveMs` / `longestActiveMs`), then advance to Lesson 2 (`HC-SR04`).
