# Hardware Inventory & Verification Tracker

Last updated: `2026-12-23`

> **CO₂ is excluded from this project.** Prioritise owned hardware and avoid unnecessary purchases.

## Owned Hardware

| Hardware | Qty | Intended Purpose | Verified Model / Markings | Supply Voltage | Signal Voltage | Status | Safety Checks Required |
| --- | --- | --- | --- | --- | --- | --- | --- |
| ESP32-S3 N16R8 development board | 2 | Sensor acquisition and Wi-Fi CSI | `YD-ESP32-S3` DevKitC-1 style, `ESP32-S3-N16R8` (16 MB Flash, 8 MB OPI PSRAM), `1117C 33` 3.3V LDO, dual USB-C (`COM` + `USB`), `IN-OUT` bridged & inspected (`2026-12-23`), macOS `COM` port `/dev/cu.usbmodem5D610967321` | USB-C 5V (`5Vin` outputs ~4.6–4.8V after bridged `IN-OUT` jumper) | 3.3V GPIO (not 5V tolerant) | **Verified** | Never connect external 5V to `5Vin` while USB is plugged in (`IN-OUT` bridged). Leave `USB-OTG` and `RGB` open. Avoid Flash (`26–32`), OPI PSRAM (`35–37`), strapping (`0, 3, 45, 46`), native USB (`19, 20`), UART0 (`43, 44`). |
| Freenove ESP32-S3 WROOM CAM | 1 | Computer vision | `FREENOVE ESP32-S3`, official `ESPRESSIF ESP32-S3-WROOM-1`, `DC-03 08-V1` camera w/ red lens tab, dual USB-C, soldered headers | USB-C 5V (`5V` header pin) | 3.3V GPIO | **Verified** (reserved for Phase 4) | Keep red lens tab fitted until Phase 4; confirm camera pin map and PSRAM config before Phase 4. |
| Feather V2 | 1 | Future expansion | `Adafruit Feather ESP32 V2` (`ESP32-PICO-MINI-02`), headers **unsoldered**, STEMMA QT cable fitted (`esp32:esp32:adafruit_feather_esp32_v2`) | USB-C 5V (`USB` pin) / LiPo | 3.3V GPIO | **Verified** | Solder perimeter headers before breadboard use; classic ESP32 pin map differs from ESP32-S3. |
| HC-SR04 ultrasonic sensor | 1 | Distance measurement | `2021` multi-mode board (`Vcc`, `Trig/SCL/Rx/I/O`, `Echo/Tx/SDA`, `Gnd`); `R2(M1)` and `R3(M2)` unpopulated → `0 0 = GPIO` mode | Pending multimeter check (likely 5V; verify IC) | Pending (assume 5V `Echo` until verified) | **Partially verified** | IC markings (`U1`–`U3`) illegible in photo — verify logic voltage with multimeter and/or use a 5V→3.3V voltage divider on `Echo` before Lesson 2. |
| PIR infrared sensor | 1 | Motion detection | `HC-SR501`, `BISS0001` controller IC + SOT-89 3.3V LDO regulator, dome-lifted silkscreen confirmed `VCC` (red diode side) / `OUT` (middle) / `GND` (top capacitor side), trigger jumper on `L` | ~4.6–5V via `5Vin` (rated 4.5–20V) | **3.3V logic** (`BISS0001` powered via onboard 3.3V LDO) | **Verified** | Snap Fresnel dome back on before testing; never reverse `VCC`/`GND`. |
| GY-302 BH1750 | 1 | Light intensity (ambient lux) | Blue `GY-302` (`V322`), pads `VCC`, `GND`, `SCL`, `SDA`, `ADDR` (unsoldered) | Pending front-IC check | Pending (I²C) | **Back verified** | Inspect front ICs (3.3V regulator / pull-ups) and solder 5-pin header before Lesson 4. |
| Microphone sensor module | 1 | Acoustic event detection | Red 4-pin module (`DO`, `+`, `G`, `AO`), large ~9.7 mm capsule consistent with `KY-037` | Plan 3.3V supply | Pending (AO / DO) | **Partially verified** | Confirm `U1` comparator IC and max AO swing before Lesson 3. |
| LDR-MH light sensor | Available | Alternative light sensing | Pending photo | Pending | Pending | Unverified | Verify supply/output voltage and whether LM393 comparator board outputs VCC on DO. |
| Arduino Uno | 1 | Optional experiments | Pending photo | 5V | 5V GPIO | Unverified | Keep 5V logic isolated from ESP32-S3 3.3V pins if ever interfaced. |

## GPIO Allocation (`YD-ESP32-S3` N16R8 Sensor Station)

> Only rows marked **Verified** are cleared for wiring. All **Provisional** rows require verification against datasheet/multimeter checks before connecting.

| Component | Signal | GPIO | Status |
| --- | --- | --- | --- |
| PIR (`HC-SR501`) | `OUT` | `4` | **Verified (Lesson 1)** — wired to `5Vin`, `GND`, `GPIO 4` (see [01_pir_wiring.md](../wiring/01_pir_wiring.md)) |
| Ultrasonic (`HC-SR04`) | `TRIG` | `5` | Provisional |
| Ultrasonic (`HC-SR04`) | `ECHO` | `6` | Provisional (verify voltage / divider required if 5V `Echo`) |
| Microphone (`KY-037`?) | `AO` | `1` | Provisional (ADC1 channel; confirm max voltage) |
| Microphone (`KY-037`?) | `DO` | `7` | Provisional |
| BH1750 (`GY-302`) | `SDA` | `8` | Provisional |
| BH1750 (`GY-302`) | `SCL` | `9` | Provisional |
