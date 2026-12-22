# AGENTS.md — Engineering & Safety Guardrails

These rules apply to all AI coding agents and contributors working in `tillyes-home-guardian`.

## 1. Pre-Change Repository Check

Before modifying files, compiling, or flashing:
1. Run `git status`, `git branch --show-current`, and `git log -n 3 --oneline`.
2. Preserve any existing uncommitted user changes.
3. Never silently overwrite working firmware or experimental records.
4. Never run `git push` without explicit instruction from the user.

## 2. Hardware-First Electrical Safety

1. Never provide final wiring instructions or assert exact pin connections until the following are verified from hardware photographs or official datasheets:
   - Exact board variant and pin silkscreen labels
   - Sensor supply voltage (VCC)
   - Sensor output/signal logic voltage
   - Strapping pins, flash pins, and PSRAM pin conflicts (especially on ESP32-S3 N16R8)
   - Common ground (`GND`)
   - Voltage divider calculations where needed
   - Power budget / current requirements
2. **Never assume a 5V sensor output can connect directly to a 3.3V ESP32-S3 GPIO.** In particular, a standard HC-SR04 Echo pin outputs 5V when powered at 5V and requires voltage reduction.

## 3. Anti-Stale-Build Provenance Protocol

To prevent running stale builds or validating outdated flashes:
1. Every firmware sketch must print a structured boot banner over Serial containing:
   - `FW_NAME`
   - `FW_VERSION`
   - `BUILD_GIT_SHA` (append `-dirty` when the working tree has uncommitted changes)
   - `BUILD_DATE`
   - `BUILD_TIME`
   - `FQBN` (exact board/option string used to compile)
   - Active GPIO pin mapping
2. Never treat a Serial Monitor log as validating new code unless the boot banner matches the freshly compiled source, Git SHA, and build timestamp.
3. Always distinguish **Compilation Verified** (`arduino-cli compile` succeeded) from **Hardware Validated** (flashed to physical hardware, boot banner matched, and physical stimulus tested).

## 4. Experimental & Data Integrity

1. Explicitly distinguish simulated or synthetic data from real physical sensor readings.
2. Never fabricate sensor readings, accuracy scores, evaluation metrics, or arbitrary confidence percentages.
3. Document known failures, anomalies, false positives/negatives, and unresolved issues openly.
4. Keep evaluation splits leak-free across recording sessions, rooms, days, and participants (no overlapping time windows across train/test).

## 5. Privacy & Credentials

1. Keep `.env`, `secrets.h`, Wi-Fi/MQTT credentials, private raw images, database files, and captured sensor datasets out of Git.
2. Do not record conversations.
3. Do not expose ESP32 camera servers directly to the public internet.

## 6. Teaching & Pacing Discipline

1. Work incrementally; do not rush ahead across phases.
2. Teach electronics and embedded C++ from first principles, leveraging the user's data engineering background where helpful.
3. Do not dump large blocks of unexplained code; explain unfamiliar C++ types, syntax, and memory behavior (e.g., `unsigned long` sizing and rollover).
4. Prompt the user to predict experimental outcomes before revealing expected results.
5. Create repository directories only as they become necessary.

## 7. Handover Discipline

Update `PROJECT_STATUS.md` and `CHANGELOG.md` after every milestone so future agents and sessions inherit an accurate ground truth covering completed milestones, verified hardware, validated wiring, firmware versions, experiments, limitations, and next steps.
