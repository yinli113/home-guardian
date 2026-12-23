# Changelog

All notable changes to `tillyes-home-guardian` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Planned
- Hardware validation of Lesson 1 (`01_pir` v`0.1.0`): wire, flash, verify boot banner, and log Experiments 1A–1D results.
- Multimeter verification of `HC-SR04` `Echo` voltage before Lesson 2.

## [0.2.0] - 2026-12-23

### Added
- `firmware/experiments/01_pir/01_pir.ino` (`0.1.0`): non-blocking `millis()` PIR edge-detection sketch with 30 s warm-up tagging and structured boot provenance banner (**Compilation Verified** via `arduino-cli`, 284,795 B flash / 22,460 B RAM).
- `docs/wiring/01_pir_wiring.md`: verified `YD-ESP32-S3` N16R8 ↔ `HC-SR501` wiring diagram, pin table, controls guide, safety checklist, and reserved-pin reference.
- `docs/lessons/01_pir_motion.md`: complete 15-section Phase 1, Lesson 1 study guide and prediction-first experiment log.

### Changed
- Relocated canonical repository to `/Users/yinli/Desktop/tillyes-home-guardian`.
- Updated `docs/hardware/hardware_inventory.md` and `PROJECT_STATUS.md` with photo-verified hardware details, bridged `IN-OUT` jumper status, macOS `COM` port (`/dev/cu.usbmodem5D610967321`), and `GPIO 4` verification for Lesson 1.

## [0.1.0] - 2026-12-22

### Added
- Initialised independent local repository structure and `.gitignore` (protecting secrets, build artifacts, databases, and private captures).
- Added `.env.example` placeholder configuration for Phase 2+ networking.
- Added `README.md` with core research question, 6 sensing modalities (CO₂ excluded), 7-phase roadmap, privacy commitments, and detected macOS toolchain.
- Added `AGENTS.md` defining pre-change Git checks, electrical safety gates, anti-stale-build provenance banners, experimental integrity, privacy rules, and teaching discipline.
- Added `PROJECT_STATUS.md` handover document tracking Phase 1, Lesson 1 status as blocked pending hardware photo verification.
- Added `docs/hardware/hardware_inventory.md` recording owned hardware (all unverified) and provisional GPIO allocation.
