# Lesson 1 Wiring Guide — HC-SR501 PIR to YD-ESP32-S3 (N16R8)

Last updated: `2026-12-23`
Status: **Verified hardware & pinout — ready to wire (unplug USB first)**

## Verified Hardware Summary

- **Microcontroller:** `YD-ESP32-S3` DevKitC-1 style board (`ESP32-S3-N16R8`, 16 MB Flash, 8 MB OPI PSRAM, `1117C 33` 3.3V regulator)
  - **`IN-OUT` solder jumper:** Bridged and visually inspected (`2026-12-23`), routing USB 5V (~4.6–4.8V after input diode) out to the `5Vin` header pin.
  - **`USB-OTG` jumper:** Open (leave open).
  - **`RGB` jumper:** Open (leave open).
  - **macOS `COM` port:** `/dev/cu.usbmodem5D610967321` (USB-to-UART bridge; use `CDCOnBoot=default`).
- **PIR Sensor:** `HC-SR501`
  - **Controller IC:** `BISS0001` fed by onboard SOT-89 3.3V LDO regulator.
  - **Logic level:** `OUT` is **3.3V logic** — safe for direct connection to ESP32-S3 `GPIO 4` (no voltage divider required).
  - **Pin order (dome-lifted silkscreen verified):** `VCC` (nearest red glass diode) | `OUT` (middle) | `GND` (nearest top capacitor).
  - **Trigger jumper:** Currently on **`L`** (single-trigger / non-repeatable).

## ASCII Circuit Diagram

```text
  YD-ESP32-S3 (ESP32-S3-N16R8)                  HC-SR501 PIR Sensor
  (Component side, antennas left)               (Back PCB, header right)
  +------------------------------+              +-----------------------+
  |                              |              | [L/H]  BISS0001  (C)  |
  |              5Vin [o]--------+--------------+--[o] VCC (near diode) |
  |               GND [o]--------+--+           |  [o] OUT (middle)     |
  |                              |  |  +--------+--[o] GND (near cap)   |
  |            GPIO 4 [o]--------+--+--+        +-----------------------+
  |                              |  |
  |  (COM USB-C -> MacBook Pro)  |  +---> GND wire connects to GND pin
  +------------------------------+
```

*Cleaner pin-to-pin view:*

```text
  YD-ESP32-S3 Pin     Wire Role         HC-SR501 Pin (back PCB)
  ---------------     ---------         -----------------------
  5Vin                Power (~4.7V) --> VCC  (nearest red glass diode)
  GPIO 4              Signal (3.3V) <-- OUT  (middle pin)
  GND                 Ground (0V)   --- GND  (nearest top capacitor)
```

## Wiring Table

| YD-ESP32-S3 Pin | Signal Direction | Wire Colour (Suggestion) | HC-SR501 Pin | Physical Cue on HC-SR501 Back PCB |
| --- | --- | --- | --- | --- |
| `5Vin` | ESP32 → PIR power | Red | `VCC` | Nearest the red glass protection diode |
| `GPIO 4` | PIR → ESP32 input (3.3V) | Yellow / Orange | `OUT` | Middle pin of the 3-pin header |
| `GND` | Common ground (0V) | Black / Blue | `GND` | Nearest the top electrolytic capacitor |

## HC-SR501 Onboard Controls Reference

Holding the back PCB facing you with the **3-pin header on the right** and the **yellow jumper at top-left**:

| Control | Location on Back PCB | Function | Adjustment Tip |
| --- | --- | --- | --- |
| **Trigger jumper** (`L` / `H`) | Top-left yellow jumper cap | `L` = single trigger (ignores motion during hold time); `H` = repeatable/retriggerable (resets timer on ongoing motion) | Starts on `L`; test moving to `H` in Experiment 1D |
| **Time Delay (`Tx`) potentiometer** | Upper orange trimmer (nearest the yellow `L`/`H` jumper) | Controls how long `OUT` stays `HIGH` after triggering (~3 s to ~300 s) | Turn **counter-clockwise** to minimum (~3 s) for responsive Lesson 1 testing |
| **Sensitivity (`Sx`) potentiometer** | Lower orange trimmer (furthest from jumper / nearest the 3.3V regulator) | Controls op-amp gain / detection range (~3 m to ~7 m) | Start near midpoint |

> **Tip:** The exact direction of minimum/maximum can vary slightly between clones. Treat pot labels as provisional and verify actual `active_for_ms` directly in the Serial Monitor (Experiment 1D).

## Electrical Safety Checklist (Complete Before Plugging USB In)

1. **Unplug USB-C from your MacBook Pro** before connecting or moving any jumper wire.
2. **Double-check polarity:** Verify `5Vin` goes to **`VCC`** (red diode side) and `GND` goes to **`GND`** (capacitor side). Never swap `VCC` and `GND`.
3. **Confirm signal pin:** `OUT` connects to **`GPIO 4`** — verify you are not one pin off (`RST` is next to `4`, and `5` is on the other side).
4. **3.3V logic confirmed:** Onboard `BISS0001` is powered by the onboard 3.3V LDO, so `OUT` is 3.3V-safe. Do **not** connect 5V directly to any ESP32-S3 GPIO.
5. **Back-feeding ban (`IN-OUT` is bridged):** Never connect an external 5V power supply to `5Vin` while a USB cable is plugged into your MacBook Pro.
6. **Snap the white Fresnel dome back on** gently before testing (the sensor will not form alternating detection zones properly without it).
7. **Common ground verified:** Only 1 ground wire is needed between `GND` on the ESP32-S3 and `GND` on the HC-SR501.

## ESP32-S3 N16R8 Reserved Pins (Reference)

Avoid using these pins for general sensors:

| Pin Range | Function / Conflict |
| --- | --- |
| `GPIO 26–32` | Internal SPI Flash (unusable) |
| `GPIO 35–37` | Internal Octal/OPI PSRAM on `N16R8` (reserved — do not touch) |
| `GPIO 0, 3, 45, 46` | Strapping pins (affect boot mode / flash voltage) |
| `GPIO 19, 20` | Native USB-OTG (`D-`, `D+`) |
| `GPIO 43, 44` | UART0 (`TX`, `RX` connected to `COM` bridge) |
| `GPIO 48` | Onboard addressable RGB LED (currently isolated while `RGB` jumper is open) |
