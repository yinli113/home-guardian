# Hardware Inventory & Verification Tracker

Last updated: `2026-12-22`

> **CO₂ is excluded from this project.** Prioritise owned hardware and avoid unnecessary purchases.

## Owned Hardware

| Hardware | Qty | Intended Purpose | Verified Model / Markings | Supply Voltage | Signal Voltage | Status | Safety Checks Required |
| --- | --- | --- | --- | --- | --- | --- | --- |
| ESP32-S3 N16R8 development board | 2 | Sensor acquisition and Wi-Fi CSI | Pending photo | Pending (USB-C / 5V / 3.3V) | 3.3V GPIO (not 5V tolerant) | Unverified | Confirm exact board pinout, USB-C ports (`UART` vs `USB`/`OTG`), Flash pins (GPIO 26–32), OPI PSRAM pins (GPIO 35–37), strapping pins (GPIO 0, 3, 45, 46), native USB (GPIO 19, 20), UART0 (GPIO 43, 44), and onboard RGB LED pin (typically GPIO 48 or 38). |
| Freenove ESP32-S3 WROOM CAM | 1 | Computer vision | Pending photo | Pending | 3.3V GPIO | Unverified | Confirm camera pin mapping and PSRAM/flash configuration before Phase 4. |
| Feather V2 | 1 | Future expansion | Pending photo (exact model to verify) | Pending | Pending | Unverified | Verify exact MCU variant (e.g., ESP32 V2 vs other Feather V2) and pinout before use. |
| HC-SR04 ultrasonic sensor | 1 | Distance measurement | Pending photo (extra communication markings to verify) | Pending | Pending | Unverified | Verify extra markings (e.g., UART/I²C/GPIO-mode variant vs standard trigger/echo) and confirm whether Echo outputs 5V requiring a voltage divider for 3.3V ESP32-S3 GPIO. |
| PIR infrared sensor | 1 | Motion detection | Pending photo (appears to be HC-SR501; verify) | Pending | Pending | Unverified | Verify exact PCB model, `VCC`/`OUT`/`GND` pin order (clones swap pins), onboard IC (e.g., `BISS0001`), 3.3V output regulator (e.g., `7133`), potentiometers, and `H`/`L` trigger jumper. |
| GY-302 BH1750 | 1 | Light intensity (ambient lux) | Pending photo | Pending | Pending (I²C) | Unverified | Confirm onboard 3.3V regulator / pull-up voltage and I²C address (`0x23` vs `0x5C` via `ADDR` pin). |
| Microphone sensor module | 1 | Acoustic event detection | Pending photo (appears to be KY-037 or KY-038; verify) | Pending | Pending (AO / DO) | Unverified | Confirm KY-037 vs KY-038, supply voltage, comparator behavior, and maximum AO voltage against ESP32-S3 ADC range (0–3.3V). |
| LDR-MH light sensor | Available | Alternative light sensing | Pending photo | Pending | Pending | Unverified | Verify supply/output voltage and whether LM393 comparator board outputs VCC on DO. |
| Arduino Uno | 1 | Optional experiments | Pending photo | 5V | 5V GPIO | Unverified | Keep 5V logic isolated from ESP32-S3 3.3V pins if ever interfaced. |

## Provisional GPIO Allocation (Standard ESP32-S3 Sensor Station)

> **PROVISIONAL — DO NOT WIRE UNTIL VERIFIED.** These assignments must be checked against your actual board photograph and sensor voltage specifications before connecting anything.

| Component | Signal | Proposed GPIO | Status |
| --- | --- | --- | --- |
| PIR | OUT | 4 | Provisional — awaiting board & PIR photo verification |
| Ultrasonic | TRIG | 5 | Provisional |
| Ultrasonic | ECHO | 6 | Provisional (voltage divider required if 5V Echo) |
| Microphone | AO | 1 | Provisional (ADC1 channel; confirm max voltage) |
| Microphone | DO | 7 | Provisional |
| BH1750 | SDA | 8 | Provisional |
| BH1750 | SCL | 9 | Provisional |
