# PROJECT_STATUS.md

Last updated: `2027-01-02`

## Active Phase & Milestone

- **Phase**: **Phase 7 — Local Multimodal ML & Camera-Free Ablation (Leak-Free Cross-Day LOSO Splits vs. Phase 6 Rules) — HARDWARE-DATA VALIDATED**
- **Lesson**: Phase 7 complete end-to-end across **3 independent walk-test sessions / 2 days (`279` labeled seconds)** on all 4 physical ESP32 boards (`ml/features.py` strictly causal `1 s / 3 s / 5 s` trailing windows + `ml/train_eval.py` 3-fold Leave-One-Session-Out benchmark comparing Phase 6 rules vs. joint & physics-constrained room-factored local ML models across `full_multimodal` vs. `camera_free` + 7 new `gold.ml_*` DuckDB tables + Streamlit Tab 8 + `tests/test_ml_pipeline.py`), ready for **Phase 8 (Option B — RuView-Inspired Raw 25 Hz `ADR-018` CSI Streaming & Elderly Fall Impact-Then-Immobility Prototype)**
- **Status**: `Session Wrapped Cleanly (2027-01-02)` (All background daemons stopped cleanly; `database/home_guardian.duckdb` holds **`67,985`** Bronze rows / **`16`** ground-truth labeled intervals across **3 sessions / 2 days (`279 s`)** / **`50,055`** Silver CSI rows across **`329,173`** real 52-subcarrier LLTF frames (`133,146` `peer_local` + `196,027` `router_anchored`, **`0`** dropped, **`0`** malformed) / **`13,524`** 1 s fused timeline rows / **7** Phase 7 `gold.ml_*` tables; **`48/48`** repo unit tests passing)

## Completed Milestones

- **Phase 7 — Local Multimodal ML & Camera-Free Ablation (Leak-Free Cross-Day Evaluation): HARDWARE-DATA VALIDATED (`2027-01-02`):**
  - **Step 7.1 — Multi-Session Cross-Day Ground Truth (`3` sessions, `2` days, `16` intervals, `279 s`):**
    - Recorded 2 additional cross-day shuffled-order `peer_local` walk-tests (`--prep-s 10 --hold-s 20 --trim-s 1.5 --speak`): `walk_20270102_104419` (`LIT ~309–337 lux`, `85 s`) and `walk_20270102_111137` (`DIM ~7.5–10.0 lux` curtained, `86 s`, verified `-49..-50 dBm` hallway CSI beam) alongside `walk_20270101_155932` (`DIM ~15.8–17.5 lux`, `108 s`).
    - Confirmed `0` false alarms across all `35/35 s` of Day-2 `EMPTY_QUIET`, confirmed `cam01` degradation at `10 lux` (`vision_only` dropped from `88.2%` in `LIT` to `47.1%` in Session 3 `DARK_ROOM_MOTION` while physical sensors kept fused accuracy at `100.0%`), and exposed how Phase 6's rigid `z >= 3.5` CSI cutoff missed `100%` (`0/34 s`) of Day-2 sub-threshold `BED_BATH_CORRIDOR` crossings despite clean continuous separation (`static_z` median `0.90` / max `2.66` vs. `<= 0.28` across all `274` non-corridor samples in Session 3).
  - **Steps 7.2 & 7.3 — Strictly Causal Windowed Features & Leak-Free LOSO Benchmark ([ml/features.py](ml/features.py), [ml/train_eval.py](ml/train_eval.py), [requirements.txt](requirements.txt)):**
    - Installed `scikit-learn 1.10.0` (`scipy 1.18.1`, `joblib 1.6.0`) into `.venv`.
    - Built strictly causal `1 s / 3 s / 5 s` feature pipeline (`37` full features; `32` `camera_free` features with programmatic zero-`cam_*` guarantee) using cross-day baseline-relative z-scores, ratios, rolling spans, and explicit ultrasonic missingness rates (avoiding raw absolute RSSI/lux).
    - Ran 3-fold Leave-One-Session-Out (`LeaveOneGroupOut` on `session_id`, zero shared sessions, `> 5 s` boundary guard, all preprocessing fit inside each training fold) comparing `phase6_rules` (`fused_rule_baseline`) vs. joint ML (`logreg_l2`, `rf_shallow`, `hgb_reg`) vs. physics-constrained room-factored ML (`factored_logreg`, `factored_rf`) on all `279` labeled seconds:
      - **`phase6_rules` (`fused_rule_baseline`):** Occ F1 **`62.3%`** (Prec `96.3%`, Recall `46.0%`), FPR **`7.5%`**, Room Acc **`46.0%`**, Room Macro-F1 **`45.1%`**, `BED_BATH_CORRIDOR` `11.5%`.
      - **`factored_logreg` (`camera_free`, NO camera):** Occ F1 **`76.2%`**, Room Acc **`62.4%`** (`+16.4 pts`), Room Macro-F1 **`56.0%`** (`+10.9 pts`), `BED_BATH_CORRIDOR` **`59.6%`** (`+48.1 pts`), `0/52` Bedroom/Bathroom → Living Room misclassifications, FPR `45.3%`.
      - **`factored_logreg` (`full_multimodal`, with `cam01`):** Occ F1 `74.7%`, Room Acc `60.2%`, Room Macro-F1 `54.8%` — proving **zero Camera-Free Privacy Tax** once `sensor01` + `peer_local` CSI are fused!
      - **`rf_shallow` (`camera_free`):** Highest Occ F1 **`83.1%`** (vs. `81.7%` `full_multimodal`), `BED_BATH_CORRIDOR` **`63.5%`**, FPR `43.4%`.
    - **Honest Limitations Documented via Failure Audit:**
      1. **Cross-day movable-board RF shift (`FPR 43–45%` vs. rules `7.5%`):** Training on Day 2 (`-42/-49 dBm` tighter noise floor) and testing on Day 1 (`-53 dBm` wider noise floor) triggered `18/24` false alarms on Day 1 `EMPTY_QUIET` (`0.0%` FPR on Day 2 Session 2). Fixed wall mounting is required before replacing low-FPR rules with sensitive CSI ML.
      2. **Stationary physical ceiling (`LIVING_STATIONARY`):** `36/52 s` missed (`28.8%` ML vs. `7.7%` rules) when motionless outside PIR & ~15° ultrasonic cones — empirical buy-vs-build evidence for an optional future 24 GHz/60 GHz mmWave radar (`HLK-LD2450` / `MR60FDA2`).
  - **Steps 7.4 & 7.5 — Gold Persistence, Streamlit Tab 8 & Unit Tests ([dashboard/phase3_streamlit.py](dashboard/phase3_streamlit.py), [tests/test_ml_pipeline.py](tests/test_ml_pipeline.py)):**
    - Persisted 7 Phase 7 Gold tables (`gold.ml_eval_summary`, `gold.ml_eval_by_session`, `gold.ml_eval_by_scenario`, `gold.ml_eval_by_lighting`, `gold.ml_confusion_matrix`, `gold.ml_feature_importance`, `gold.ml_failure_cases`) into `database/home_guardian.duckdb`.
    - Added Streamlit **Tab 8 (`8. Phase 7 ML & Camera-Free`)** with Rules-vs-ML KPIs, ablation charts, interactive 3×3 confusion matrix heatmap, held-out permutation feature importance, lighting/session slices, failure-case audit, and one-click re-run button; upgraded **Tab 6** Plotly Fresnel map to auto-detect `peer_local` and draw the true `csi02 (Bathroom PEER TX) → csi01 (Bedroom PEER RX)` link.
    - Upgraded `vision/face_identity.py` to a 3-band honesty guard (`>= 0.38` → `"you"`, `0.18–0.38` or blurry `face_score < 0.75` → `"unverified"`, clear frontal `< 0.18` or concurrent 2nd person → `"guest"`) and added `--append` multi-day enrollment to `vision/enroll_owner.py`.
    - Added 6 unit tests in `tests/test_ml_pipeline.py` + 3-band identity guard test in `tests/test_vision_worker.py` (**`48/48`** repo unit tests passing).

- **Phase 6 — Transparent Rule-Based Multimodal Fusion, `peer_local` ESP-NOW CSI & Multi-Person `"you"`/`"guest"` Vision: HARDWARE-VALIDATED (`2027-01-01`):**
  - **Step 1 — Real-Data Multimodal Audit (`36,514` Phase 5 Bronze rows):**
    - Quantified PIR's stationary blind spot (`1,774 s` / `28.0%` of Living Room time with `is_near_zone=True` & `pir=False`), `sensor01` integer-second quantization lag (`+529 ms` median, aligned via Silver sub-second timestamps), and router-anchored corridor bleed (`86.5%` / `83/96 s` of `bathroom/csi02` active seconds in 3-board overlap were Living Room/Router bleed `63.5%`, Bedroom overlap `13.5%`, or static drift `9.4%`).
  - **Step 2 — Shared Transparent Rule Engine & Medallion Gold Parity ([data_pipeline/fusion_rules.py](data_pipeline/fusion_rules.py), [data_pipeline/transform.sql](data_pipeline/transform.sql), [dashboard/csi_room_map_server.py](dashboard/csi_room_map_server.py), [tests/test_fusion_engine.py](tests/test_fusion_engine.py)):**
    - Implemented single-source-of-truth ordered rule spec (`spec v1.0`, `R0`–`R10`) with LWT health weighting, qualitative `lighting_regime` (`PITCH_DARK` / `DIM` / `INDOOR_NORMAL` / `BRIGHT` — never penalizing camera misses in dark rooms), discrete `evidence_tier` (zero fabricated confidence %), explicit `supporting_modalities` / `conflicting_modalities`, and `link_topology` (`'router_anchored'` vs. `'peer_local'`) unlocking `R1_MULTI_ROOM_LOCAL_CONCURRENT`.
    - Added `gold.fused_home_timeline` (`10,926` 1 s rows), `gold.fused_room_episodes` (`245` stitched episodes), and `gold.fusion_ablation_summary` (`35` rows); verified **`100.0%`** exact SQL-vs-Python parity across all timeline seconds (`0` mismatches).
  - **Step 3 — Dashboards & Real-Time UI ([dashboard/phase3_streamlit.py](dashboard/phase3_streamlit.py) Tab 7, [dashboard/csi_room_map.html](dashboard/csi_room_map.html)):**
    - Added Streamlit **Tab 7 (`7. Sensor Fusion & Ablation`)** with single-vs-fused ablation charts, decision-rule & lighting breakdowns, stitched room episodes, interactive conflict explorer, and ground-truth evaluation tables; fixed Tab 6 Plotly Fresnel map aspect collapse (`height=540`, `0..14 × 0..7.6`).
    - Upgraded live 4 Hz room map (`:8769`) with Phase 6 rule/tier/lighting/conflict badges, debounced polite screen-reader announcer, `@media (forced-colors: active)` support, `YOU`/`G` identity badge, `PEER TX` indicator for `csi02`, and dedicated `csi02 (TX) → csi01 (RX)` Fresnel oval rendering.
  - **User Upgrade #2 — Multi-Person `"you"` vs. `"guest"` Local Vision ([vision/face_identity.py](vision/face_identity.py), [vision/enroll_owner.py](vision/enroll_owner.py), [vision/yolo_worker.py](vision/yolo_worker.py)):**
    - Upgraded `yolo_worker.py` (`iou=0.7, max_det=50`, `schema_version: "1.1"`) for `≥ 3` simultaneous people + 100% local in-RAM OpenCV `FaceDetectorYN` (YuNet) & `FaceRecognizerSF` (SFace 128-D) owner matching (`"you"` / `"guest"` / `"unverified"`, zero raw photos saved, official ONNX weights + numeric `owner_profile.json` gitignored in `vision/models/`).
    - Hardware-validated tripod orientation (`--rotate 180` discovered automatically via `--auto-rotate`), enrolled `6/6` poses (`face_score=0.868–0.928`), and verified live `"you"` recognition (`conf=0.90–0.93`, `sim=0.7069`).
  - **User Upgrade #3 — Dedicated ESP32-to-ESP32 `peer_local` ESP-NOW CSI ([11_peer_local_csi.ino](firmware/experiments/11_peer_local_csi/11_peer_local_csi.ino) `v0.1.0`):**
    - Unified dual-role ESP-NOW firmware forcing `WIFI_PHY_MODE_HT20` + `WIFI_PHY_RATE_MCS0_LGI` so every peer beacon carries full 52-subcarrier OFDM LLTF CSI: `csi02` (Feather V2, Bathroom) = `PEER_TX` (`25.0 Hz`, `enq_err=0`, `GIT_SHA: ecdba1f-dirty`, `BUILT: Jan  1 2027 15:01:20`); `csi01` (YD-ESP32-S3, Bedroom) = `PEER_RX` strictly MAC-filtered to `csi02` (`8C:94:DF:2E:E4:E4`, `GIT_SHA: ecdba1f-dirty`, `BUILT: Jan  1 2027 15:01:40`).
    - Updated `data_pipeline/csi_probe_worker.py` to auto-pause redundant LAN UDP probes for `peer_local` nodes.
    - Hardware-validated **`77,129`** real `peer_local` LLTF frames (`0` `fwi_frames`, `0` dropped): placing `csi01` across the Bedroom ↔ Bathroom doorway (`-52.0 dBm` quiet baseline) yielded **`0.0%` Living Room bleed** (down from **`63.5%`** under `router_anchored`) while doorway crossings produced a **`-15.8 dB` body shadow** and **`instant_z = 16.18`**!
  - **Step 4 — Local Ground-Truth Scenario Protocol & Honest 4-Board Walk-Test ([data_pipeline/label_session.py](data_pipeline/label_session.py), [data_pipeline/schema.sql](data_pipeline/schema.sql), [tests/test_ground_truth_eval.py](tests/test_ground_truth_eval.py)):**
    - Added `bronze.ground_truth_labels` (mirrored in gitignored `database/bronze/ground_truth_labels.jsonl`, tagged with `session_id` + `link_topology` for leak-free Phase 7 splits) and Gold evaluation tables (`gold.fusion_eval_summary`, `gold.fusion_eval_by_scenario`).
    - Completed live 6-scenario hands-free voice-guided 4-board walk-test (`walk_20270101_155932`, `108` labeled seconds across `EMPTY_QUIET`, `LIVING_MOVING`, `LIVING_STATIONARY`, `LIVING_NEAR_ROUTER`, `BED_BATH_CORRIDOR`, `DARK_ROOM_MOTION` at `15.8–17.5 lux` `DIM`):
      - **`fused_rule_baseline`** outperformed every single modality: **F1 `75.5%`**, **Precision `93.4%`**, **Recall `63.3%`**, **Room Acc `63.3%`**, **`0` conflicts** (vs. `pir_only` F1 `67.6%`, `vision_only` F1 `43.5%`, `ultrasonic_only` F1 `14.4%`, `csi_only_unfused` F1 `12.2%`, `acoustic_only` `0.0%`).
      - **`0 / 72 s` (`0.0%`)** Living Room / near-router bleed into `peer_local` CSI; **`0`** false alarms across all `13/13` settled `EMPTY_QUIET` seconds; **`3/3`** Bedroom ↔ Bathroom doorway passes caught cleanly (`DIRECT_LOS_CROSSING`); quantified stationary Living Room blind spot (`22.2%` when completely still outside the ~15° ultrasonic beam — motivating an optional future 24 GHz mmWave radar `HLK-LD2410`/`LD2450`).
    - All **41/41** repository unit tests pass (`2.25 s`).

- **Phase 5 — Multi-Node Wireless Wi-Fi CSI Room Map (`2nd YD-ESP32-S3` + `Adafruit Feather ESP32 V2` + Live 4-Board Fusion): HARDWARE-VALIDATED (`2026-12-31`):**
  - **Silicon & Hardware Discovery (`esptool v5.3.1 flash-id`):**
    - **`csi02` (`Adafruit Feather ESP32 V2`, `bathroom`):** Verified `ESP32-PICO-V3-02 (rev v3.1)`, **8 MB Flash (`0x20/0x4017`, 3.3V)** + Embedded PSRAM, MAC `8c:94:df:2e:e4:e4`, port `/dev/cu.usbserial-5B8E6154051`, `CONFIG_ESP_WIFI_CSI_ENABLED=y` natively enabled in `esp32-libs 3.3.12` (identical `wifi_csi_config_t` / `wifi_csi_info_t` structs to ESP32-S3). **Finding:** macOS USB-UART bridge drops bytes at `921600` baud; `UploadSpeed=460800` flashes reliably (`16.0 s`, hash verified); classic ESP32 sets `first_word_invalid=1` on LLTF frames (auto-mirrored subcarrier `+2 → +1`).
    - **`csi01` (2nd `YD-ESP32-S3`, `bedroom`):** Verified `ESP32-S3 (QFN56) rev v0.2`, **16 MB Quad Flash (`0x68/0x4018`) + 8 MB OPI PSRAM (`AP_3v3`)**, MAC `ec:d6:1b:24:d0:b4`, port `/dev/cu.usbmodem5D4F0841461`, FQBN `esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default`, `fwi_frames=0`, flatter RF passband (`subcarrier_std ≈ 0.28` vs. classic ESP32 `0.41`).
  - **Unified Wireless CSI-over-MQTT Firmware ([10_wifi_csi_mqtt.ino](firmware/experiments/10_wifi_csi_mqtt/10_wifi_csi_mqtt.ino) `v0.1.0`):**
    - Single compile-time parameterized sketch (`HG_STR` macros for `NODE_DEVICE_ID`, `NODE_LOCATION`, `TARGET_FQBN`, `BUILD_GIT_SHA`) flashed & boot-provenance verified on both `csi02` (`bathroom`, `GIT_SHA: 4ba7488-dirty`, `BUILT: Dec 31 2026 11:47:59`) and `csi01` (`bedroom`, `GIT_SHA: 4ba7488-dirty`, `BUILT: Dec 31 2026 12:01:16`).
    - Core-0/Core-1 spinlock-guarded 16-slot static CSI ring buffer, `WIFI_PS_NONE`, router BSSID filter, AGC normalization across 52 active LLTF subcarriers, on-device dual-delta (`instant_delta`/`peak` + calm-air adaptive `static_delta`/`peak`), 3-band subcarrier spectrum (`band_low`, `band_mid`, `band_high`, `subcarrier_std`), millisecond-precision UTC NTP (`gettimeofday()`), UDP probe listener (`:3333`), and retained QoS-1 MQTT LWT (`home/<loc>/<id>/status`) publishing lean 4 Hz JSON to `home/<loc>/<id>/csi`.
  - **Auto-Discovering LAN UDP Probe Worker ([data_pipeline/csi_probe_worker.py](data_pipeline/csi_probe_worker.py)):**
    - Subscribes to `home/+/+/status`, automatically discovers online `role="wifi_csi"` nodes (`csi01` & `csi02`), enforces private-LAN-only target IPs (`is_local_lan_ip`), sends staggered 25 Hz 8-byte UDP probes (`0` errors), and automatically pauses/resumes probes on live MQTT LWT `"offline"`/`"online"` transitions (hardware-validated live on `csi01`).
  - **Medallion Silver/Gold CSI Upgrade ([data_pipeline/transform.sql](data_pipeline/transform.sql), [data_pipeline/build_medallion.py](data_pipeline/build_medallion.py)):**
    - Added `silver.csi_readings` (3-sample rolling median, trailing 35th-percentile quiet baseline, unclipped MAD robust z-scores `instant_z`/`static_z`, 1 s hysteresis, `CSI × RSSI` geometry tags `DIRECT_LOS_CROSSING` / `OFF_AXIS_MULTIPATH` / `STATIONARY_PRESENCE` / `QUIET` / `WARMUP` / `NO_CSI_FRAMES`, calibrated `static_delta >= 0.14` & `static_z >= 3.5` to reject classic-ESP32 quiet drift).
    - Added `gold.csi_activity_1m` and whole-home `gold.room_presence_1m` (`livingroom` + `bedroom` + `bathroom`); enriched `gold.occupancy_sessions` & `gold.zone_transitions` with `'wifi_csi'` in `evidence_sources` and extended `gold.device_health_hourly` with CSI RF frame/drop metrics.
  - **Multi-Room Visualization ([dashboard/phase3_streamlit.py](dashboard/phase3_streamlit.py) Tab 6 + Real-Time 4 Hz SSE Map [dashboard/csi_room_map_server.py](dashboard/csi_room_map_server.py) / [dashboard/csi_room_map.html](dashboard/csi_room_map.html)):**
    - Added Streamlit **Tab 6 (`6. Wi-Fi CSI Room Map`)** + all-rooms Tab 4 device/LWT health.
    - Built zero-dependency sub-second (`~250 ms`) real-time movement & Fresnel CSI dashboard on `http://127.0.0.1:8769/` with draggable nodes, Shared-Router-Apex disambiguation, Living Room `sensor01` PIR priority, live `instant_z`/`static_z`/RSSI sparklines, chronological movement event trail, and `dark-mode` / `prefers-reduced-motion` accessibility compliance.
  - **4-Board / 3-Room Real Hardware Validation & Honest RF Physics Findings:**
    - Captured **`36,514`** Bronze rows (`0` malformed), **`25,392`** Silver CSI rows across **`168,719` real 52-subcarrier LLTF frames (`0` dropped)**:
      - **`bathroom / csi02`** (`192.168.0.250`): `16,377` rows (`108,218` frames, `0` drops), mean RSSI `-54.1 dBm`, `subcarrier_std = 0.409`, peak `instant_z = 12.55`, peak `static_z = 24.31` (`107` `DIRECT_LOS_CROSSING`, `309` `OFF_AXIS_MULTIPATH`, `573` `STATIONARY_PRESENCE`, `15,384` `QUIET`).
      - **`bedroom / csi01`** (`192.168.0.85`): `9,015` rows (`60,501` frames, `0` drops), mean RSSI `-38.5 dBm`, `subcarrier_std = 0.280`, peak `instant_z = 8.90`, peak `static_z = 34.81` (`51` `DIRECT_LOS_CROSSING`, `75` `OFF_AXIS_MULTIPATH`, `39` `STATIONARY_PRESENCE`, `8,836` `QUIET`).
    - **Honest RF Physics Finding Documented:** Router-anchored 1×1 Fresnel links (`Router → csi02`) span the entire TX–RX corridor across the living room; walking near the Living Room router outside `sensor01`'s PIR cone still perturbs the living-room half of the `Router → csi02` beam (1-D along-beam ambiguity). Solved partially via Shared-Router-Apex & Living Room PIR disambiguation, and removed misleading diagonal wall-cutting trajectories in favor of honest room/beam indicators + chronological event log; true doorway-only isolation motivates a dedicated doorway-local peer TX→RX link (e.g., ESP-NOW across a single doorway) in a future phase.
    - All **21/21** repository unit tests pass (`test_serial_monitor.py`, `test_medallion_pipeline.py`, `test_vision_worker.py`, `test_csi_probe_worker.py`, `test_realtime_room_map.py`).

- **Phase 4 — Event-Triggered Vision (`Freenove ESP32-S3 WROOM CAM` + Local Apple Silicon MPS YOLO): HARDWARE-VALIDATED (`2026-12-30`):**
  - **Silicon & Hardware Discovery (`esptool v5.3.1 flash-id` on `/dev/cu.usbmodem5D2F0830241`):**
    - Verified `ESP32-S3 (QFN56) rev v0.2`, MAC `7c:0c:5f:4e:c4:84`, **`8 MB` Quad Flash** (`0x20/0x4017` — **`N8R8`**, *not* `N16R8` like Board #1!), **`8 MB` Embedded OPI PSRAM (`AP_3v3`)**, WCH CH343 USB-UART bridge.
    - Verified FQBN: `esp32:esp32:esp32s3:FlashSize=8M,PartitionScheme=default_8MB,PSRAM=opi,CDCOnBoot=default`.
    - Verified `DC-03 08-V1` camera module is **GalaxyCore `GC0308` (`PID=0x009b`)** on `CAMERA_MODEL_ESP32S3_EYE` pins (`SIOD=4, SIOC=5, XCLK=15, PCLK=13, VSYNC=6, HREF=7, Y2..Y9=11,9,8,10,12,18,17,16`), outputting native `640×480` VGA `RGB565` (no hardware JPEG encoder → automatic fallback to software `frame2jpg(quality=80)` in PSRAM).
  - **Local-LAN-Only Snapshot Firmware ([09_cam_snapshot.ino](firmware/experiments/09_cam_snapshot/09_cam_snapshot.ino) `v0.1.1`):**
    - Flashed & hardware-validated (`GIT_SHA: 9442402-dirty`, `BUILT: Dec 30 2026 11:05:31`, LAN IP `192.168.0.179`, RSSI `-36 dBm`, UTC NTP synced).
    - Privacy-first design: single on-demand JPEG `GET /capture` + JSON `GET /health` on local LAN only (zero continuous video stream, zero SD recording, onboard blue LED `GPIO 2` lights briefly *only* during active capture, retained QoS-1 MQTT LWT on `home/livingroom/cam01/status`).
  - **Event-Triggered Local YOLO Worker ([vision/yolo_worker.py](vision/yolo_worker.py)):**
    - Installed native Python `3.14` Apple Silicon wheels (`torch 2.16.0`, `torchvision 0.29.2`, `ultralytics 8.4.265`; `yolo11n.pt` cached locally in gitignored `vision/models/`).
    - Auto-discovers `cam01` LAN URL from retained `home/livingroom/cam01/status`, enforces LAN-only URLs, runs 100% in-memory JPEG inference on Apple Silicon **MPS** (`15.4–33.5 ms` warm inference after 1-frame startup warm-up, `~276 ms` ESP32-S3 capture + SW JPEG encode, `~388–555 ms` median end-to-end), discards raw pixels immediately, and publishes lightweight structured JSON (`person_detected`, `person_count`, `max_person_conf`, `detected_classes`, normalized `(cx, cy, w, h)` centroids, latencies) to `home/livingroom/cam01/vision`.
    - Added `--rotate {0,90,180,270}` in-RAM orientation correction after diagnosing 90° sideways `GC0308` output when standing the Freenove PCB vertically (`--rotate 270`).
  - **Medallion & Streamlit Phase 4 Upgrade ([data_pipeline/transform.sql](data_pipeline/transform.sql), [dashboard/phase3_streamlit.py](dashboard/phase3_streamlit.py)):**
    - Added `silver.vision_detections` & `gold.vision_trigger_accuracy`, enriched `gold.occupancy_sessions` (`[-2s, +10s]`) and `gold.zone_transitions` (`[-2s, +10s]`) with `'cam_yolo'` in `evidence_sources` and vision confirmation columns, and added Streamlit **Tab 5 (`5. Vision Verification (YOLO)`)** + multi-node Tab 4 LWT health.
  - **Dual-Board Hardware Validation (`sensor01` + `cam01` → DuckDB Medallion):**
    - Collected `49` live event-triggered snapshots across all 3 trigger classes (`35` `PIR_MOTION_START`, `11` `LIGHT_CHANGE`, `3` `ULTRASONIC_STEP`); verified `bronze.mqtt_raw` = `7,150` (`0` malformed), `silver.vision_detections` = `49`, and live 4-modality Gold corroboration in `gold.occupancy_sessions` (`evidence_sources = ['pir', 'ultrasonic', 'lux', 'cam_yolo']`, Sessions `#24` & `#32`) and `gold.zone_transitions` (`['pir', 'ultrasonic', 'cam_yolo']`, Transition `#602`).
    - **Real hardware findings documented:** `GC0308`'s narrow ~55–60° FoV vs. `HC-SR501` PIR's ~110° cone (plus waist-level close-up framing hiding head/shoulders and 90° vertical PCB orientation before `--rotate 270`) produced low desk-level confirmation rates (`2/49` across tests) and 1 low-res false object class (`'bicycle'`, safely isolated from `person_detected`). Recommends elevated corner mounting (~1.5–2.0 m looking down) for full-body framing in production.
    - All **12/12** repository unit tests pass ([test_serial_monitor.py](tests/test_serial_monitor.py) + [test_medallion_pipeline.py](tests/test_medallion_pipeline.py) + [test_vision_worker.py](tests/test_vision_worker.py)).

- **Phase 3 — Local Data Engineering (DuckDB Bronze/Silver/Gold + Streamlit): HARDWARE-VALIDATED (`2026-12-28`):**
  - Created local Python virtual environment (`.venv`, gitignored) and reproducible [requirements.txt](requirements.txt) (`duckdb`, `paho-mqtt`, `streamlit`, `pandas`, `plotly`).
  - Built 100% local-first DuckDB Medallion pipeline in `database/home_guardian.duckdb` (gitignored):
    - [data_pipeline/schema.sql](data_pipeline/schema.sql): immutable `bronze.mqtt_raw` table with deterministic SHA-256 `ingest_id` PK for idempotent backfills.
    - [data_pipeline/transform.sql](data_pipeline/transform.sql): reproducible Silver & Gold SQL (`silver.malformed_raw`, `silver.device_status`, `silver.sensor_readings`, `gold.activity_1m`, `gold.occupancy_sessions`, `gold.zone_transitions`, `gold.false_alarm_breakdown`, `gold.device_health_hourly`), keyed multi-node on `(location, device_id, event_ts)` for seamless Phase 4 (CAM) & Phase 5 (multi-link CSI) upgrades.
    - **Step-aware + cross-modal ultrasonic filter in Silver:** Uses 1 Hz telemetry neighbors + `±2 s` PIR corroboration to separate uncorroborated single-sample glitches (`SPIKE_FILTERED`), PIR-corroborated brief pass-throughs (`FAST_CROSSING`), and real rapid exits/entries (`STEP_DEPART` / `STEP_ENTER`, avoiding naive slew-rate ratchet deadlock).
    - [data_pipeline/bronze_ingestor.py](data_pipeline/bronze_ingestor.py): dual-mode idempotent JSONL backfill + live `paho-mqtt` subscriber with short-lived batched commits (`3 s` flush, `15 s` Silver/Gold auto-rebuild) so Streamlit reads concurrently with zero DuckDB file-lock contention.
    - [data_pipeline/build_medallion.py](data_pipeline/build_medallion.py): standalone reproducible CLI builder with quality-metrics reporting.
    - [dashboard/phase3_streamlit.py](dashboard/phase3_streamlit.py): 4-tab local Streamlit analytics dashboard (`http://127.0.0.1:8501/`) answering occupancy, spatial zone transitions, false-alarm & ultrasonic filter audit, and hourly device/LWT health.
    - [tests/test_medallion_pipeline.py](tests/test_medallion_pipeline.py): automated `unittest` coverage (5/5 repo unit tests passing).
  - Backfilled 4,588 real Phase 2 MQTT packets (`mqtt_session_2026-12-28T04-02-13-208Z.jsonl`) and validated live `v0.1.1` ingestion into `database/home_guardian.duckdb`: isolated 2,346 stuck-`sound_do` false alarms vs. 12 real analog claps, filtered 81 uncorroborated ultrasonic spikes while preserving 428 real step transitions and 51 PIR-corroborated fast crossings.

- **Phase 2 Completion — LWT Unplug Test & `07_multisensor_mqtt` `v0.1.1` Acoustic Fix: HARDWARE-VALIDATED (`2026-12-28`):**
  - **LWT unplug test verified:** Abrupt USB power disconnect triggered Mosquitto broker timeout and retained `"status":"offline"` LWT publish after **23 s** (`1798430766` → `1798430789`, matching MQTT 3.1.1 `1.5 × 15 s keepAlive = 22.5 s`).
  - **Acoustic diagnosis & `v0.1.1` fix:** Diagnosed missed single claps in `v0.1.0` as 90% cooldown lockout (from stuck `sound_do=true` spam every `500 ms`) + 95% telemetry peak loss (`50 ms` window vs. `1000 ms` publish). Upgraded [07_multisensor_mqtt.ino](firmware/experiments/07_multisensor_mqtt/07_multisensor_mqtt.ino) to `v0.1.1` (`GIT_SHA: f285417-dirty`, `BUILT: Dec 28 2026 15:21:17`) with 1-second analog peak-hold (`telemetrySoundPeakP2p`) and analog-only `SOUND_EVENT` trigger (`SOUND_EVENT_P2P_THRESH = 80`, calibrated from real quiet-room `p50=5, p95=10, p99=34`). Boot provenance verified over Serial and single-clap instant spike verified live on Board #1.
  - **CSI video review (`csi energy 2.mov`):** Documented Silver filtering requirements for Phase 5 (adaptive quiet baseline separating `instant_delta` vs. `static_delta`, rolling median + hysteresis, unclipped robust z-scores, and `CSI × RSSI` geometry tagging distinguishing off-axis multipath from direct-LOS crossings).

- **Phase 5 Preview — Wi-Fi CSI Probe (`08_wifi_csi_probe` `v0.1.0`): HARDWARE-VALIDATED (`2026-12-27`):**
  - Confirmed `CONFIG_ESP_WIFI_CSI_ENABLED=1` natively enabled in `esp32:esp32` `3.3.12`.
  - Flashed and **hardware-validated** [08_wifi_csi_probe.ino](firmware/experiments/08_wifi_csi_probe/08_wifi_csi_probe.ino) (`v0.1.0`, `GIT_SHA: 326772d-dirty`) streaming live AGC-normalized **52-subcarrier LLTF CSI** frames (`ch=1`, `rssi=-27 dBm`, `nf=-97 dBm`, `fwi=0`, ~14–20 Hz via 30 Hz Mac UDP probe) alongside `PIR` (`GPIO 4`).
  - Built and launched live CSI Explorer ([csi_monitor_server.py](dashboard/csi_monitor_server.py) + [csi_monitor.html](dashboard/csi_monitor.html)) on `http://127.0.0.1:8768/` with 52-subcarrier spectrum, scrolling waterfall heatmap, CSI-vs-RSSI-vs-PIR comparison chart, Pause/Resume, and Quiet Baseline recalibration.
  - **Real hardware observation (Fresnel Zone effect):** Crossing directly between the Wi-Fi router and the ESP32-S3 produced heavy red ripples across the 52-subcarrier waterfall alongside simultaneous CSI Motion Energy + RSSI movement (direct-path shadowing + multipath diffraction), whereas off-axis motion produced far smaller changes. Confirms why Phase 5 should place TX and RX across a doorway/corridor using the 2nd ESP32-S3.

- **Phase 2, Lesson 3 — Multisensor over MQTT + NTP + RSSI: HARDWARE-VALIDATED (`2026-12-27`):**
  - Flashed and **hardware-validated** [07_multisensor_mqtt.ino](firmware/experiments/07_multisensor_mqtt/07_multisensor_mqtt.ino) (`v0.1.0`, `GIT_SHA: 326772d-dirty`) on `/dev/cu.usbmodem5D610967321`.
  - Verified live wireless MQTT delivery on `192.168.0.24:1883`:
    - Retained birth message on `home/livingroom/sensor01/status` (`"status":"online"`, IP `192.168.0.170`, RSSI `-32 dBm`).
    - 1 Hz JSON `v1.1` telemetry on `home/livingroom/sensor01/telemetry` (`STATE: MONITORING`, `ntp_synced: true`, `utc_iso8601: "2026-12-27T09:24:53Z"`, `distance_cm: 208.3`, `light_lux: 115.0–121.7`, `sound_level_raw: 4–5`, `rssi_dbm: -33`, `ultrasonic_ok: true`, `bh1750_ok: true`).
    - Live event stream on `home/livingroom/sensor01/event`.
  - **Real hardware finding:** `sound_do` stayed `true` while `sound_level_raw` was `4–5`, causing repeated `SOUND_EVENT` packets every `500 ms` — needs the blue trimmer pot on the `KY-037`/`KY-038` rotated slightly until the trigger LED turns off in quiet air.

- **Phase 2, Lesson 2 — Local Mosquitto MQTT Broker: COMPLETE (`2026-12-27`):**
  - Installed `mosquitto` `2.1.2_2` via Homebrew and `PubSubClient` `2.8.0` via `arduino-cli`.
  - Created local-first broker config [mqtt/mosquitto.conf](mqtt/mosquitto.conf) (`listener 1883 0.0.0.0`, `persistence false`, verbose stderr logging).
  - Verified live LAN pub/sub and retained message delivery on Mac LAN IP `192.168.0.24:1883` (`home/livingroom/sensor01/status`).

- **Phase 2, Lesson 1 — Wi-Fi Station + RSSI + NTP Sync: COMPLETE (Hardware-Validated, `2026-12-27`):**
  - Flashed and **hardware-validated** [06_wifi_ntp.ino](firmware/experiments/06_wifi_ntp/06_wifi_ntp.ino) (`v0.1.0`, `GIT_SHA: 326772d-dirty`, `BUILT: Dec 27 2026 16:31:32`) on `/dev/cu.usbmodem5D610967321`.
  - Confirmed `.gitignore`-protected `secrets.h` workflow (`secrets.h.example` tracked; real credentials never enter Git).
  - Observed real router initial `Association refused` recovery via non-blocking 10 s reconnect loop (`t=11.1 s` retry → connected at `t=13.2 s`, IP `192.168.0.170`, RSSI `-31` to `-34 dBm`).
  - Verified live UTC NTP sync transition (`epoch_s: 28` → `ntp_synced: true`, `utc_iso8601: "2026-12-27T09:12:27Z"`, matching wall clock to the second).
  - Verified `mic_adc1_raw` on `GPIO 10` (`ADC1_CH9`) stayed steady (`283–286`) with Wi-Fi active and `free_heap` stable at `272,956 B`.

- **Phase 1 — Embedded Systems Fundamentals: COMPLETE (Hardware-Validated, `2026-12-27`):**
  - Integrated all 4 physical sensors (`HC-SR501` PIR, `HC-SR04 / RCWL-9603D` ultrasonic, `KY-037`/`KY-038` microphone, `GY-302` BH1750 light sensor) on a single `YD-ESP32-S3` N16R8 board using a new breadboard (replaced previous breadboard that had a dead `+` rail clip).
  - Flashed and **hardware-validated** [05_multisensor.ino](firmware/experiments/05_multisensor/05_multisensor.ino) (`v0.1.2`) with non-blocking `millis()` scheduling, `CHANGE` hardware interrupt on PIR, 5-sample ultrasonic median filter, 50 ms acoustic peak-to-peak window, BH1750 auto-recovery, and Phase-2-ready JSON telemetry + event packets (`STATE: MONITORING`).
  - Added voltmeter/bus wiring diagnostic sketch [00_diagnostics.ino](firmware/experiments/00_diagnostics/00_diagnostics.ino) (`v0.1.0`).
  - Built and validated the live multisensor monitor dashboard ([lesson5_monitor.html](dashboard/lesson5_monitor.html) + stdlib SSE bridge [lesson5_monitor_server.py](dashboard/lesson5_monitor_server.py)) on `http://127.0.0.1:8765/` with wall-clock `HH:MM:SS` chart timestamps, hover crosshair, and `received_at` JSONL logging.
  - Added interactive breadboard wiring diagram [05_multisensor_breadboard.html](docs/wiring/05_multisensor_breadboard.html).
- **Earlier Foundation Milestones (`2026-12-22` – `2026-12-24`):**
  - Independent Git repository initialised locally at `/Users/yinli/Desktop/tillyes-home-guardian` on branch `main` (no remote configured; no push performed).
  - macOS embedded toolchain audited: `arduino-cli` `1.5.1`, `esp32:esp32` core `3.3.12`, Python `3.14.7`, Git `2.39.5`, Homebrew `/opt/homebrew/bin/brew`.
  - Engineering guardrails ([AGENTS.md](AGENTS.md)), project overview ([README.md](README.md)), changelog ([CHANGELOG.md](CHANGELOG.md)), environment template ([.env.example](.env.example)), hardware inventory ([docs/hardware/hardware_inventory.md](docs/hardware/hardware_inventory.md)), Lesson 1 docs/firmware (`01_pir` `v0.1.0`), and initial serial monitor ([serial_monitor.py](dashboard/serial_monitor.py) + [test_serial_monitor.py](tests/test_serial_monitor.py)) created.
  - Target ESP32-S3 chip verified: `ESP32-S3 (QFN56) rev v0.2`, `8 MB PSRAM (AP_3v3)`, MAC `ec:d6:1b:24:27:24`, `COM`/`UART` port `/dev/cu.usbmodem5D610967321`.

## Current Hardware Verification Status

| Hardware | Qty | Verification Status |
| --- | --- | --- |
| ESP32-S3 N16R8 development board | 2 | **Hardware-Validated (Both Boards)** (`YD-ESP32-S3` N16R8: Board #1 `sensor01` MAC `ec:d6:1b:24:27:24` `/dev/cu.usbmodem5D610967321`; Board #2 `csi01` bedroom MAC `ec:d6:1b:24:d0:b4` `/dev/cu.usbmodem5D4F0841461`, FQBN `esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default`) |
| PIR infrared sensor (`HC-SR501`) | 1 | **Hardware-Validated** (`BISS0001` + 3.3V LDO, `VCC → 5V`, `OUT → GPIO 4`, `GND → - rail`) |
| Ultrasonic sensor (`HC-SR04 / RCWL-9603D`) | 1 | **Hardware-Validated** (`M1=0 M2=0` GPIO mode, 3.3V-capable — `Vcc → 3.3V + rail`, no voltage divider needed, `Trig → GPIO 5`, `Echo → GPIO 6`) |
| GY-302 BH1750 light sensor | 1 | **Hardware-Validated** (I²C `0x23`, `VCC → 3.3V + rail`, `SDA → GPIO 8`, `SCL → GPIO 9`, `ADDR → NC`) |
| Microphone sensor module (`KY-037`/`KY-038`) | 1 | **Hardware-Validated** (`+ → 3.3V + rail`, `AO → GPIO 10` (`ADC1_CH9`, Wi-Fi safe), `DO → GPIO 7`) |
| Feather V2 | 1 | **Hardware-Validated (Wi-Fi CSI)** (`Adafruit Feather ESP32 V2`, `ESP32-PICO-V3-02` rev `v3.1`, 8 MB Flash `0x20/0x4017` + Embedded PSRAM, MAC `8c:94:df:2e:e4:e4`, `/dev/cu.usbserial-5B8E6154051`, FQBN `esp32:esp32:adafruit_feather_esp32_v2:UploadSpeed=460800`; headers unsoldered, bare USB RF CSI) |
| Freenove ESP32-S3 WROOM CAM | 1 | **Hardware-Validated** (`ESP32-S3-WROOM-1 N8R8`, 8 MB Flash + 8 MB OPI PSRAM, MAC `7c:0c:5f:4e:c4:84`, `GC0308` PID `0x009b` VGA RGB565 + SW JPEG, `UART` CH343 `/dev/cu.usbmodem5D2F0830241`, FQBN `esp32:esp32:esp32s3:FlashSize=8M,PartitionScheme=default_8MB,PSRAM=opi,CDCOnBoot=default`) |
| LDR-MH light sensor | Available | Unverified — awaiting photo (optional alternative) |
| Arduino Uno | 1 | Unverified — awaiting photo (optional) |

## Validated Wiring (`YD-ESP32-S3` N16R8 — Top-Row Breadboard Layout)

- **Power Rails (new breadboard, verified):**
  - `+` rail: `3.3V` from ESP32-S3 `3V3` pin (feeds Ultrasonic `Vcc`, BH1750 `VCC`, Microphone `+`)
  - `-` rail: `GND` from ESP32-S3 `GND` pin (common ground for all 4 sensors)
  - Direct `5V` wire: `5Vin` → PIR `VCC` (separate from the 3.3V `+` rail; never connect external 5V to `5Vin` while USB is plugged in)
- **Verified Signal Pinout:**
  - **PIR (`HC-SR501`):** `OUT → GPIO 4` (`CHANGE` interrupt)
  - **Ultrasonic (`HC-SR04 / RCWL-9603D`, `M1=0 M2=0`):** `Trig → GPIO 5`, `Echo → GPIO 6` (3.3V supply & logic, no divider needed)
  - **BH1750 (`GY-302`, I²C `0x23`):** `SDA → GPIO 8`, `SCL → GPIO 9`, `ADDR → NC`
  - **Microphone (`KY-037`/`KY-038`):** `AO → GPIO 10` (`ADC1_CH9` — relocated from `GPIO 1` because the bottom row is blocked on the single breadboard; **100% Wi-Fi safe for Phase 2**), `DO → GPIO 7`
- **Diagram:** [docs/wiring/05_multisensor_breadboard.html](docs/wiring/05_multisensor_breadboard.html)

## Firmware Versions

| Sketch | Version | FQBN | Status |
| --- | --- | --- | --- |
| `firmware/experiments/01_pir/01_pir.ino` | `0.1.0` | `esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default` | Flashed & boot-verified (`b8b9aa3`) |
| `firmware/experiments/00_diagnostics/00_diagnostics.ino` | `0.1.0` | `esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default` | Hardware-validated diagnostic sketch (identified dead `+` rail on previous breadboard) |
| `firmware/experiments/05_multisensor/05_multisensor.ino` | `0.1.2` | `esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default` | **Hardware-Validated** (`STATE: MONITORING`, all 4 sensors streaming live simultaneously) |
| `firmware/experiments/06_wifi_ntp/06_wifi_ntp.ino` | `0.1.0` | `esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default` | **Hardware-Validated** (`326772d-dirty`: Wi-Fi `192.168.0.170`, RSSI `-31` to `-34 dBm`, UTC NTP synced, `GPIO 10` ADC1 steady) |
| `firmware/experiments/07_multisensor_mqtt/07_multisensor_mqtt.ino` | `0.1.1` | `esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default` | **Hardware-Validated** (`f285417-dirty`: live MQTT telemetry/event/status on `192.168.0.24:1883`, LWT unplug verified at 23 s, 1 s analog peak-hold + `AO >= 80` single-clap validated, zero `sound_do` spam) |
| `firmware/experiments/08_wifi_csi_probe/08_wifi_csi_probe.ino` | `0.1.0` | `esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default` | **Hardware-Validated** (`326772d-dirty`: live 52-subcarrier LLTF CSI on `ch=1`, `rssi=-27 dBm`, `nf=-97 dBm`, `fwi=0`, streaming to `:8768`) |
| `firmware/experiments/09_cam_snapshot/09_cam_snapshot.ino` | `0.1.1` | `esp32:esp32:esp32s3:FlashSize=8M,PartitionScheme=default_8MB,PSRAM=opi,CDCOnBoot=default` | **Hardware-Validated** (`9442402-dirty`: `GC0308` PID `0x009b` `RGB565_SW_JPEG` VGA in OPI PSRAM, LAN `/health` + `/capture` on `192.168.0.179`, `GPIO 2` privacy LED, retained MQTT LWT on `home/livingroom/cam01/status`) |
| `firmware/experiments/10_wifi_csi_mqtt/10_wifi_csi_mqtt.ino` | `0.1.0` | `esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default` (`csi01`) · `esp32:esp32:adafruit_feather_esp32_v2:UploadSpeed=460800` (`csi02`) | **Hardware-Validated (Both Nodes)** (`4ba7488-dirty`: unified router-anchored 4 Hz AGC-normalized 52-subcarrier LLTF CSI over MQTT + ms UTC NTP + LWT; `196,027` real RF frames captured across `bedroom/csi01` & `bathroom/csi02` with `0` dropped frames) |
| `firmware/experiments/11_peer_local_csi/11_peer_local_csi.ino` | `0.1.0` | `esp32:esp32:adafruit_feather_esp32_v2:UploadSpeed=460800` (`csi02`, `PEER_TX`) · `esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default` (`csi01`, `PEER_RX`) | **Hardware-Validated (Active on `csi02` & `csi01`)** (`ecdba1f-dirty`: dedicated same-channel 25 Hz HT20 MCS0 ESP-NOW OFDM peer link `csi02 → csi01` with `link_topology: "peer_local"`, `77,129` real LLTF frames, `0` `fwi_frames`, `0` drops, `0.0%` Living Room bleed, peak `instant_z = 16.18` on doorway crossing) |

## Real Hardware Observations Recorded (Phase 1)

- **PIR (`HC-SR501`):** Most sensitive to movement; binary output only (blind to stationary people).
- **Ultrasonic (`HC-SR04 / RCWL-9603D`):** Tracks distance cleanly at steady angles, but jumps high on fast or angled motion (candidate for Phase 3 slew-rate / jump filtering in the Silver layer).
- **Ambient Light (`GY-302` BH1750):** Rock-steady baseline lux; responds cleanly to shadows and room light toggles.
- **Microphone (`KY-037`/`KY-038`):** Low sensitivity without AGC; needs a lower `SOUND_EVENT_P2P_THRESH` tuned to the quiet room baseline (currently `200`).
- **Breadboard Failure Diagnosed:** Previous breadboard had a dead `+` rail clip (diagnosed with `00_diagnostics.ino`); swapping to a new breadboard resolved power delivery to all 3.3V sensors.

## Known Limitations & Phase 2 Prerequisites

- **FQBN invariant:** Always keep `CDCOnBoot=default` (never `cdc`) when flashing via the `COM`/`UART` USB-C port (`/dev/cu.usbmodem5D610967321`).
- **Phase 2 Toolchain Status (verified `2026-12-27`):**
  - `mosquitto` `2.1.2_2` installed via Homebrew (`/opt/homebrew/opt/mosquitto/sbin/mosquitto`), local LAN config at [mqtt/mosquitto.conf](mqtt/mosquitto.conf), Mac LAN IP `192.168.0.24:1883`.
  - `PubSubClient` `2.8.0` installed via `arduino-cli`.
  - Gitignored `secrets.h` created for `06_wifi_ntp`; copy/extend for `07_multisensor_mqtt` (`WIFI_SSID`, `WIFI_PASSWORD`, `MQTT_BROKER_HOST="192.168.0.24"`).
- **Local-First Scope:** All Phase 2 networking runs on the local LAN (ESP32-S3 → local Mac Mosquitto broker on port `1883`); no cloud services or Databricks required.
- **Pending Future Tuning:** Tune `SOUND_EVENT_P2P_THRESH` from quiet-room baseline and add ultrasonic jump/slew-rate filtering in Phase 3.

## Immediate Next Steps (Next Session — Starting Phase 8)

1. **Phase 8 (Option B) — RuView-Inspired Raw 25 Hz `ADR-018` CSI & Elderly Fall Impact-Then-Immobility Prototype:** Keep `csi02` (`PEER_TX`) and `11_peer_local_csi` untouched; add a clean sibling sketch (`12_csi_raw_udp`) streaming raw 52-subcarrier I/Q frames in MIT-licensed RuView `ADR-018` UDP format (`0xC5110001`) at 25 Hz to Python, plus phase-acceleration + post-impact immobility DSP (tested honestly on controlled mat/pillow-drop simulations vs. normal sitting/walking; optional temporary `yolo11n-pose` teacher alignment for coarse posture labels).
2. **Optional Nighttime `< 5 lux` (`PITCH_DARK`) Bonus Session:** Whenever convenient after sunset, run one 2-minute `label_session.py --guided --speak` session at `< 5.0 lux` and click "Re-run Phase 7 LOSO Benchmark" in Streamlit Tab 8 to append the pitch-dark lighting slice automatically.
3. **Optional Future Hardware Upgrades (Phase 9):**
   - **24 GHz 2D Radar (`HLK-LD2450`) / 60 GHz Fall Radar (`Seeed MR60FDA2`):** Closes the proven `LIVING_STATIONARY` physical blind spot (`28.8%` ML ceiling), renders a live polar `(X, Y)` radar plot, and provides height-aware (`Z`) elderly fall detection even in dark/steamy bathrooms.
   - **915 MHz LoRa Fail-Safe Alerting (AU ISM band):** Battery-backed emergency alert backup (`FALL_ALERT` / `WIFI_DOWN`) if home Wi-Fi or router power fails.
