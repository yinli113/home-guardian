# Hardware Inventory & Verification Tracker

Last updated: `2026-12-31`

> **CO₂ is excluded from this project.** Prioritise owned hardware and avoid unnecessary purchases.

## Owned Hardware

| Hardware | Qty | Intended Purpose | Verified Model / Markings | Supply Voltage | Signal Voltage | Status | Safety Checks Required |
| --- | --- | --- | --- | --- | --- | --- | --- |
| ESP32-S3 N16R8 development board | 2 | Sensor acquisition (`sensor01`) and Wi-Fi CSI (`csi01`) | `YD-ESP32-S3` DevKitC-1 style, `ESP32-S3-N16R8` (16 MB Quad Flash `0x68/0x4018`, 8 MB Embedded OPI PSRAM `AP_3v3`, rev `v0.2`), `1117C 33` 3.3V LDO, dual USB-C (`COM` + `USB`), `IN-OUT` bridged & inspected (`2026-12-23`). **Board #1 (`sensor01`):** MAC `ec:d6:1b:24:27:24`, port `/dev/cu.usbmodem5D610967321`. **Board #2 (`csi01`, bedroom):** MAC `ec:d6:1b:24:d0:b4`, port `/dev/cu.usbmodem5D4F0841461` (`esptool v5.3.1` verified `2026-12-31`). | USB-C 5V (`5Vin` outputs ~4.6–4.8V after bridged `IN-OUT` jumper) | 3.3V GPIO (not 5V tolerant) | **Hardware-Validated (Both Boards)** | Never connect external 5V to `5Vin` while USB is plugged in (`IN-OUT` bridged). Leave `USB-OTG` and `RGB` open. Keep `CDCOnBoot=default` (not `cdc`). Avoid Flash (`26–32`), OPI PSRAM (`35–37`), strapping (`0, 3, 45, 46`), native USB (`19, 20`), UART0 (`43, 44`). Laptop USB power may drop if host sleeps. |
| Freenove ESP32-S3 WROOM CAM | 1 | Computer vision (`cam01`) | `FREENOVE ESP32-S3`, official `ESPRESSIF ESP32-S3-WROOM-1` **`N8R8`** (`ESP32-S3 QFN56 rev v0.2`, **8 MB Quad Flash `0x20/0x4017`**, **8 MB OPI PSRAM `AP_3v3`**, MAC `7c:0c:5f:4e:c4:84`), **`GC0308` (`PID=0x009b`)** `DC-03 08-V1` VGA (`640×480`) raw RGB565 camera module (no HW JPEG — uses SW `frame2jpg`), dual USB-C (`UART` CH343 on `/dev/cu.usbmodem5D2F0830241` + `OTG`), soldered headers | USB-C 5V (`5V` header pin) | 3.3V GPIO | **Hardware-Validated (Boot + Camera DMA OK)** | Use `FlashSize=8M,PartitionScheme=default_8MB,PSRAM=opi,CDCOnBoot=default` (8 MB flash, NOT 16 MB). Camera uses `CAMERA_MODEL_ESP32S3_EYE` pins (`4–13, 15–18`); onboard blue LED `GPIO 2` used as snapshot privacy indicator; avoid Flash (`26–32`), OPI PSRAM (`35–37`), USB-OTG (`19–20`), UART0 (`43–44`). Never expose HTTP server to public internet. |
| Feather V2 | 1 | Wireless Wi-Fi CSI (`csi02`) | `Adafruit Feather ESP32 V2`, **`ESP32-PICO-V3-02` (rev `v3.1`)**, **8 MB Flash (`0x20/0x4017`, 3.3V)** + Embedded PSRAM, MAC `8c:94:df:2e:e4:e4`, macOS port `/dev/cu.usbserial-5B8E6154051` (`esptool v5.3.1` verified `2026-12-31`), headers unsoldered (not needed for bare USB RF CSI), STEMMA QT I²C cable fitted. Verified FQBN: `esp32:esp32:adafruit_feather_esp32_v2:UploadSpeed=460800`. | USB-C 5V (`USB` pin) / LiPo | 3.3V GPIO | **Hardware-Validated (Wi-Fi CSI OK)** | Flash at **`UploadSpeed=460800`** on macOS (`921600` drops frames on USB-UART bridge). Classic ESP32 sets `first_word_invalid=1` on LLTF frames (auto-mirrored in `10_wifi_csi_mqtt`). Keep bare PCB & 5V mains charger strictly dry and away from bathroom water/steam. Solder perimeter headers before any breadboard use. |
| HC-SR04 ultrasonic sensor | 1 | Distance measurement | `HC-SR04 / RCWL-9603D` (`2021` multi-mode board; `R2(M1)=0`, `R3(M2)=0` → GPIO mode) | **3.3V** (`+` rail) | **3.3V logic** (no voltage divider needed at 3.3V supply) | **Hardware-Validated** | Power from the 3.3V `+` rail only (if ever moved to 5V, `Echo` would need a voltage divider). Jumps high on fast/angled motion — filter in Phase 3. |
| PIR infrared sensor | 1 | Motion detection | `HC-SR501`, `BISS0001` controller IC + SOT-89 3.3V LDO regulator, dome-lifted silkscreen confirmed `VCC` (red diode side) / `OUT` (middle) / `GND` (top capacitor side), trigger jumper on `L` | **5V** direct wire from `5Vin` (separate from 3.3V rail; rated 4.5–20V) | **3.3V logic** (`BISS0001` powered via onboard 3.3V LDO) | **Hardware-Validated** | Keep Fresnel dome fitted; never bridge `5Vin` onto the 3.3V `+` rail; never reverse `VCC`/`GND`. |
| GY-302 BH1750 | 1 | Light intensity (ambient lux) | Blue `GY-302` (`V322`), I²C address `0x23` (`ADDR` left NC) | **3.3V** (`+` rail) | **3.3V I²C** (`SDA`, `SCL`) | **Hardware-Validated** | Keep `ADDR` unconnected (`0x23`) or tied low. Rock-steady baseline lux verified in Lesson 5. |
| Microphone sensor module | 1 | Acoustic event detection | Red 4-pin module (`KY-037`/`KY-038`, `DO`, `+`, `G`, `AO`) | **3.3V** (`+` rail) | **3.3V analog (`AO`) / digital (`DO`)** | **Hardware-Validated** | Low sensitivity without AGC; tune `SOUND_EVENT_P2P_THRESH` to quiet room baseline. Uses `ADC1` (`GPIO 10`) so analog reads stay 100% Wi-Fi safe. |
| LDR-MH light sensor | Available | Alternative light sensing | Pending photo | Pending | Pending | Unverified | Verify supply/output voltage and whether LM393 comparator board outputs VCC on DO. |
| Arduino Uno | 1 | Optional experiments | Pending photo | 5V | 5V GPIO | Unverified | Keep 5V logic isolated from ESP32-S3 3.3V pins if ever interfaced. |

## GPIO Allocation (`YD-ESP32-S3` N16R8 — Top-Row Breadboard Layout)

All 7 sensor GPIOs below are **Hardware-Validated** simultaneously in `05_multisensor` `v0.1.2` (`STATE: MONITORING`) and are safe for Phase 2 Wi-Fi operation (no ADC2, strapping, flash, or OPI PSRAM conflicts).

| Component | Signal | GPIO | Power / Notes | Status |
| --- | --- | --- | --- | --- |
| PIR (`HC-SR501`) | `OUT` | `4` | `VCC → 5Vin` (direct wire), `GND → - rail`; `CHANGE` hardware interrupt | **Hardware-Validated (Phase 1)** |
| Ultrasonic (`HC-SR04 / RCWL-9603D`) | `TRIG` | `5` | `Vcc → 3.3V + rail`, `Gnd → - rail`; `M1=0 M2=0` GPIO mode | **Hardware-Validated (Phase 1)** |
| Ultrasonic (`HC-SR04 / RCWL-9603D`) | `ECHO` | `6` | 3.3V logic (no divider needed at 3.3V supply) | **Hardware-Validated (Phase 1)** |
| Microphone (`KY-037`/`KY-038`) | `DO` | `7` | `+ → 3.3V + rail`, `G → - rail`; digital threshold output | **Hardware-Validated (Phase 1)** |
| BH1750 (`GY-302`) | `SDA` | `8` | `VCC → 3.3V + rail`, `GND → - rail`, `ADDR → NC` (I²C `0x23`) | **Hardware-Validated (Phase 1)** |
| BH1750 (`GY-302`) | `SCL` | `9` | I²C clock | **Hardware-Validated (Phase 1)** |
| Microphone (`KY-037`/`KY-038`) | `AO` | `10` | `ADC1_CH9` (moved from `GPIO 1` due to single-breadboard bottom-row layout; **100% Wi-Fi safe**) | **Hardware-Validated (Phase 1)** |
