# Phase 1, Lesson 1 — PIR Motion Detection

Last updated: `2026-12-23`
Firmware: `firmware/experiments/01_pir/01_pir.ino` (`01_pir` v`0.1.0`)
Status: **Compilation Verified — Hardware Validation Pending**

---

## 1. Learning Objectives

By the end of Lesson 1, you will be able to:
- Explain how a passive infrared (PIR) sensor detects moving warm bodies using blackbody radiation, dual pyroelectric elements, and a Fresnel lens.
- Read a 3-pin digital sensor safely on an ESP32-S3 (`VCC`, `OUT`, `GND`).
- Distinguish `pinMode(pin, INPUT)` from `INPUT_PULLUP` and read logic levels with `digitalRead()`.
- Detect **rising edges** (`LOW → HIGH`) and **falling edges** (`HIGH → LOW`) instead of spamming raw states.
- Use `unsigned long` and `millis()` for rollover-safe, non-blocking timing.
- Verify firmware provenance on Serial Monitor so you never validate a stale build.

---

## 2. Underlying Physical Principles

- **Blackbody thermal radiation:** Every object above absolute zero emits infrared light. Human skin (~310 K) peaks around **9.4 μm** (long-wave infrared, LWIR) — invisible to human eyes and blocked by standard window glass.
- **Passive differential sensing:** Unlike ultrasonic or radar, a PIR emits no energy. Inside its metal window sit **two pyroelectric sensing elements** wired in opposition. Think of them as a hardware **spatial high-pass filter** (analogous to first-differencing a time series):
  - Slow, uniform room warming affects both elements equally and cancels to zero.
  - When a warm body sweeps across one element before the other, the differential voltage spikes, and the `BISS0001` controller IC translates that transient into a digital `HIGH` pulse.
- **Fresnel lens:** The white faceted HDPE plastic dome is transparent to LWIR and divides the room into alternating sensitive and blind zones. Walking across zone boundaries generates repeated differential pulses, boosting range and sensitivity.
- **Connection to TillYes Home Guardian:** PIR works in complete darkness and preserves visual privacy, yet is blind to a motionless person and sensitive to warm drafts. Those complementary failure modes are why we combine it with ultrasonic, acoustic, light, Wi-Fi CSI, and event-triggered vision.

---

## 3. Component Identification

| Component | Verified Identity | Key Details |
| --- | --- | --- |
| Microcontroller | `YD-ESP32-S3` (`ESP32-S3-N16R8`) | 16 MB Flash, 8 MB OPI PSRAM, `1117C 33` 3.3V LDO, `IN-OUT` jumper bridged (`2026-12-23`), macOS `COM` port `/dev/cu.usbmodem5D610967321` |
| Sensor | `HC-SR501` PIR module | `BISS0001` IC + SOT-89 3.3V LDO (`OUT` is 3.3V logic), dome-lifted silkscreen verified `VCC` / `OUT` / `GND`, trigger jumper on `L` |

---

## 4. Required Equipment

- `YD-ESP32-S3` (`ESP32-S3-N16R8`) development board
- `HC-SR501` PIR motion sensor (with Fresnel dome fitted)
- 3 female-to-female (or male-to-female via breadboard) jumper wires
- Data-capable USB-C cable plugged into your MacBook Pro and the board's **`COM`** port
- Small flathead screwdriver (optional, to adjust `Tx` / `Sx` trimmers)

---

## 5. Circuit Diagram

See [01_pir_wiring.md](../wiring/01_pir_wiring.md) for the complete wiring guide and reserved-pin reference.

```text
  YD-ESP32-S3 Pin     Wire Role         HC-SR501 Pin (back PCB)
  ---------------     ---------         -----------------------
  5Vin                Power (~4.7V) --> VCC  (nearest red glass diode)
  GPIO 4              Signal (3.3V) <-- OUT  (middle pin)
  GND                 Ground (0V)   --- GND  (nearest top capacitor)
```

---

## 6. Wiring Table

| YD-ESP32-S3 | Signal | HC-SR501 | Physical Check |
| --- | --- | --- | --- |
| `5Vin` | ~4.6–4.8V supply (USB via bridged `IN-OUT`) | `VCC` | Pin nearest red glass protection diode |
| `GPIO 4` | Digital input (3.3V logic) | `OUT` | Middle pin |
| `GND` | Common ground (0V) | `GND` | Pin nearest top electrolytic capacitor |

---

## 7. Electrical Safety Checks

- Unplug USB-C before wiring or rewiring.
- Verify `VCC` vs `GND` orientation against the silkscreen under the dome.
- Confirm `OUT` goes to `GPIO 4` (not `RST` next to it).
- Never connect external 5V power to `5Vin` while USB is plugged in (`IN-OUT` is bridged).
- Keep the white Fresnel dome snapped back onto the HC-SR501 during experiments.

---

## 8. Complete Working Code

Source file: [01_pir.ino](../../firmware/experiments/01_pir/01_pir.ino)

Compile and upload with provenance (replace `<COMMIT_SHA>` with the short Git commit SHA, e.g. from `git rev-parse --short HEAD`):

```bash
# Compile only
arduino-cli compile \
  --fqbn esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default \
  --warnings default \
  --build-path /tmp/tillyes-01-pir-build \
  --build-property 'compiler.cpp.extra_flags=-DBUILD_GIT_SHA="<COMMIT_SHA>"' \
  /Users/yinli/Desktop/tillyes-home-guardian/firmware/experiments/01_pir

# Upload via COM port
arduino-cli upload \
  --fqbn esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default \
  --port /dev/cu.usbmodem5D610967321 \
  --input-dir /tmp/tillyes-01-pir-build

# Open Serial Monitor (press Ctrl+C to exit)
arduino-cli monitor \
  --port /dev/cu.usbmodem5D610967321 \
  --config baudrate=115200
```

---

## 9. Line-by-Line Code Explanation

- **`#ifndef BUILD_GIT_SHA` / `#define BUILD_GIT_SHA "untagged"` / `#endif`:** Preprocessor guard that injects the Git SHA passed by `arduino-cli` at compile time, falling back to `"untagged"` if omitted. This prevents mistaking an old flashed binary for a fresh edit.
- **`constexpr char FW_NAME[] = "01_pir";` (and `FW_VERSION`, `TARGET_FQBN`):** Compile-time constants stored cleanly without wasting mutable RAM.
- **`constexpr uint8_t PIR_PIN = 4;`:** `uint8_t` is an **unsigned 8-bit integer** (1 byte, range `0–255`) — appropriate for GPIO pin numbers.
- **`constexpr uint32_t SERIAL_BAUD = 115200;`:** `uint32_t` is an **unsigned 32-bit integer** (4 bytes, range `0–4,294,967,295`) — needed because `115200` exceeds 8-bit (`255`) and signed 16-bit (`32,767`).
- **`unsigned long` (e.g. `WARMUP_MS`, `bootMs`, `lastPollMs`, `lastEdgeMs`):** On the 32-bit ESP32-S3, `unsigned long` is **4 bytes (32 bits)**, holding `0` to `4,294,967,295` milliseconds (~**49.7 days**).
  - **Why subtraction matters on rollover:** `if (nowMs - lastPollMs < POLL_INTERVAL_MS)` stays mathematically accurate even when `millis()` wraps around from `4,294,967,295` back to `0`, because unsigned modular arithmetic yields the exact elapsed interval. By contrast, `if (nowMs >= lastPollMs + POLL_INTERVAL_MS)` breaks at rollover.
- **`bool previousMotion = false;`:** Stores binary state (`false` = `LOW` / no motion, `true` = `HIGH` / motion).
- **`pinMode(PIR_PIN, INPUT);`:** Configures `GPIO 4` as a high-impedance digital input. We use `INPUT` (not `INPUT_PULLUP`) because the `BISS0001` actively drives `OUT` to both 0V (`LOW`) and 3.3V (`HIGH`).
- **`previousMotion = (digitalRead(PIR_PIN) == HIGH);`:** Reads the pin voltage (`LOW` ≈ 0V, `HIGH` ≈ 3.3V) and seeds `previousMotion` so boot doesn't emit a bogus edge.
- **Rising & falling edge detection (`if (currentMotion != previousMotion)`):** Like `.diff()` in pandas/SQL `LAG()`, we only emit a Serial line when state **changes** — `LOW → HIGH` is a **rising edge** (motion started), and `HIGH → LOW` is a **falling edge** (motion cleared).
- **`warmupComplete`:** During the first 30 s, `HC-SR501` capacitive circuits stabilise and often glitch. Edges still print tagged `[WARMUP]`, while `motionEventCount` counts only post-warm-up `[EVENT]` rising edges.

---

## 10. Expected Serial Monitor Output

> **Note:** The block below is a **SIMULATED/EXPECTED EXAMPLE — NOT REAL HARDWARE DATA**. Your actual `GIT_SHA`, `BUILT` timestamp, and millisecond timings will reflect your real build and physical tests.

```text
========================================
TillYes Home Guardian — Boot Provenance
FW_NAME:     01_pir
FW_VERSION:  0.1.0
GIT_SHA:     <your-short-sha>
BUILT:       Dec 23 2026 12:50:00
FQBN:        esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default
PIR_PIN:     GPIO 4 (INPUT)
WARMUP_MS:   30000
INIT_STATE:  LOW
========================================
[t=500 ms] [WARMUP] Stabilising PIR for 30 s. Edges tagged [WARMUP].
[t=30500 ms] [READY] Warm-up complete (30 s elapsed). Tracking motion edges.
[t=34150 ms] [EVENT] RISING_EDGE (LOW -> HIGH) | motion=DETECTED | quiet_for_ms=33650 | events=1
[t=37250 ms] [EVENT] FALLING_EDGE (HIGH -> LOW) | motion=CLEARED | active_for_ms=3100 | events=1
```

---

## 11. Troubleshooting Guide

| Symptom | Likely Cause | Fix |
| --- | --- | --- |
| Blank Serial Monitor / garbled characters | Wrong baud rate, or wrong USB-C port (`USB` instead of `COM`) | Confirm cable is in **`COM`**, baud rate is `115200`, and press **`RST`** button once with Monitor open |
| `Resource busy` / upload fails | Serial Monitor is holding `/dev/cu.usbmodem5D610967321` open | Press `Ctrl+C` to close Monitor before running `arduino-cli upload` |
| Always stuck `HIGH` or stays `HIGH` for minutes | `Tx` time-delay pot turned up high, or still warming up | Wait 30–60 s motionless; turn the upper pot (nearest yellow jumper) counter-clockwise |
| Never triggers (`INIT_STATE: LOW` forever) | Swapped `VCC`/`GND`, `OUT` on wrong GPIO, or loose jumper | Unplug USB, re-check `5Vin → VCC`, `GPIO 4 → OUT`, `GND → GND`, and ensure dome is fitted |
| Rapid random triggers with empty room | Warm air draft, window sunlight, or warm electronics nearby | Aim PIR away from vents, windows, and the laptop exhaust fan |
| Upload fails with `Failed to connect` | Board did not enter bootloader | Hold **`BOOT`**, tap **`RST`**, release **`BOOT`**, then retry upload |

---

## 12. Practical Experiments (Predict First!)

Write down your **prediction** before running each test, then paste your real Serial Monitor output to record genuine results below.

- **Experiment 1A — Warm-up behaviour:** Press `RST`, leave the room/desk completely still for 40 s. *Predict:* will any `[WARMUP]` edges appear before `[READY]`?
- **Experiment 1B — Stillness freeze:** After `[READY]`, wave your hand once to trigger `RISING_EDGE`, then freeze completely still for 30 s. *Predict:* does `OUT` stay `HIGH` while you stay present and still, or fall back `LOW`?
- **Experiment 1C — Sideways vs straight-on motion:** Walk (or move your hand) ~1.5 m **sideways across** the dome, wait for `FALLING_EDGE`, then move **straight toward** the dome centre. *Predict:* which direction triggers more reliably and why?
- **Experiment 1D — Trigger jumper (`L` vs `H`) & `Tx` delay:** Measure `active_for_ms` while continuously waving for 10 s with jumper on **`L`**. Unplug USB, move jumper to **`H`**, plug back in, wait for `[READY]`, and repeat. *Predict:* how will `active_for_ms` differ between `L` and `H`?

### Experimental Results Log (Fill With Real Hardware Data Only)

| Experiment | Prediction | Observed Serial Output / `active_for_ms` | Notes / Surprise |
| --- | --- | --- | --- |
| 1A — Warm-up | *(pending)* | *(pending real run)* | |
| 1B — Stillness freeze | *(pending)* | *(pending real run)* | |
| 1C — Sideways vs head-on | *(pending)* | *(pending real run)* | |
| 1D — Jumper `L` vs `H` | *(pending)* | *(pending real run)* | |

---

## 13. Questions to Test Your Understanding

1. Why does the HC-SR501 output still read **3.3V-safe** even though we power `VCC` from `5Vin`?
2. Why does the firmware use `nowMs - lastPollMs < POLL_INTERVAL_MS` instead of `delay(50)` or `nowMs >= lastPollMs + POLL_INTERVAL_MS`?
3. What would happen to false-positive and false-negative rates if we placed a PIR sensor behind a closed glass window?
4. Why do we track `BUILD_GIT_SHA` and `__DATE__`/`__TIME__` in the boot banner instead of assuming an upload succeeded?

---

## 14. Small Independent Programming Exercise

Extend `01_pir.ino` to track post-warm-up occupancy duration statistics:
1. Add two `unsigned long` variables: `totalActiveMs = 0;` and `longestActiveMs = 0;`.
2. On every post-warm-up **`FALLING_EDGE`** (`warmupComplete == true`), add `durationMs` to `totalActiveMs` and update `longestActiveMs` if `durationMs > longestActiveMs`.
3. Print `total_active_ms=... | longest_active_ms=...` on the `FALLING_EDGE` line.
4. Bump `FW_VERSION` to `"0.1.1"`, recompile, upload, and verify `"0.1.1"` appears in your Serial Monitor boot banner.

---

## 15. Documentation Updates Checklist

- [x] `firmware/experiments/01_pir/01_pir.ino` created and compile-verified (`0.1.0`).
- [x] `docs/wiring/01_pir_wiring.md` created with verified wiring table and safety checks.
- [x] `docs/hardware/hardware_inventory.md` updated from hardware photos & `IN-OUT` bridge check.
- [x] `PROJECT_STATUS.md` and `CHANGELOG.md` updated.
- [ ] Physical wiring, upload, boot-banner check, and Experiments 1A–1D results logged.
