# Changelog

All notable changes to `tillyes-home-guardian` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

## [0.7.0] - 2027-01-02

### Added
- `ml/features.py`: strictly causal `1 s / 3 s / 5 s` trailing sliding-window multimodal feature pipeline reading DuckDB Silver streams (`sensor01`, 4 Hz `peer_local` `csi01`, and optional `cam01`), using cross-day baseline-relative z-scores/ratios/spans (avoiding raw absolute RSSI/lux), explicit ultrasonic missingness rates, and programmatic modality masks (`full_multimodal`, `camera_free` with zero `cam_*` columns, `sensor01_only`, `csi_only`, `vision_only`).
- `ml/train_eval.py`: leak-free Leave-One-Session-Out (`LeaveOneGroupOut` on `session_id` with session-disjoint & `> 5 s` temporal boundary verification and in-fold `Pipeline` preprocessing) benchmark comparing `phase6_rules` (`fused_rule_baseline`) against joint ML (`logreg_l2`, `rf_shallow`, `hgb_reg`) and physics-constrained room-factored ML (`factored_logreg`, `factored_rf`), with `--write-duckdb` persisting 7 Gold tables (`gold.ml_eval_summary`, `gold.ml_eval_by_session`, `gold.ml_eval_by_scenario`, `gold.ml_eval_by_lighting`, `gold.ml_confusion_matrix`, `gold.ml_feature_importance`, `gold.ml_failure_cases`).
- `tests/test_ml_pipeline.py`: 6 unit tests verifying strict zero-future-leakage causality, camera-free feature isolation, session/temporal leakage guards, synthetic LOSO corridor recovery, DuckDB Gold persistence, and Streamlit Tab 8 syntax/hooks (`47/47` repo unit tests passing).

### Changed
- `requirements.txt`: added `scikit-learn>=1.6.0` (installed `scikit-learn 1.10.0`, `scipy 1.18.1`, `joblib 1.6.0` in `.venv`).
- `dashboard/phase3_streamlit.py`: added Tab 8 (`8. Phase 7 ML & Camera-Free`) surfacing Rules-vs-ML KPIs, camera-free ablation charts, interactive 3×3 confusion matrix heatmap, held-out permutation feature importance, per-session/lighting slices, failure-case audit, and one-click re-run button; upgraded Tab 6 Plotly Fresnel map to auto-detect `peer_local` and draw the true `csi02 (Bathroom PEER TX) → csi01 (Bedroom PEER RX)` link with `PEER TX` badge instead of stale Phase 5 router triangles.
- `vision/face_identity.py`, `vision/enroll_owner.py` & `tests/test_vision_worker.py`: upgraded identity assignment to a 3-band honesty rule (`>= 0.38` → `"you"`, `0.18–0.38` or blurry `face_score < 0.75` → `"unverified"`, clear frontal `< 0.18` or concurrent 2nd person → `"guest"`) preventing false `"guest"` alerts on side-profile/lighting-shifted VGA frames, and added `--append` multi-day enrollment mode (`48/48` repo unit tests passing).
- `PROJECT_STATUS.md`: updated with Phase 7 completion, 3-session cross-day real-data metrics, honest failure audit, and Phase 8 roadmap (RuView-inspired raw 25 Hz `ADR-018` CSI + elderly fall prototype).

### Verified (Hardware Data)
- **Phase 7 Cross-Day Ground Truth & Leak-Free LOSO Benchmark (`2027-01-02`):**
  - Collected 2 additional shuffled-order cross-day 4-board walk-test sessions (`walk_20270102_104419` `LIT ~309–337 lux` `85 s`; `walk_20270102_111137` curtained `DIM ~7.5–10.0 lux` `86 s`), bringing `database/home_guardian.duckdb` to **`67,985`** Bronze rows (`0` malformed), **`16`** labeled intervals across **3 sessions / 2 days (`279 s`)**, and **`329,173`** real 52-subcarrier LLTF CSI frames (`133,146` `peer_local` + `196,027` `router_anchored`, `0` dropped).
  - Out-of-fold 3-fold LOSO results across all `279 s`: **`factored_logreg` (`camera_free`, zero camera)** beat `phase6_rules` on Occ F1 (**`76.2%`** vs. `62.3%`), Room Acc (**`62.4%`** vs. `46.0%`), Room Macro-F1 (**`56.0%`** vs. `45.1%`), and `BED_BATH_CORRIDOR` (**`59.6%`** vs. `11.5%`, `0/52` cross-room misclassifications), while matching/beating `full_multimodal` (`60.2%` Room Acc / `54.8%` Macro-F1 — **zero Camera-Free Privacy Tax**); `rf_shallow` (`camera_free`) reached **`83.1%`** Occ F1 and **`63.5%`** on `BED_BATH_CORRIDOR`.
  - Documented two honest limitations: movable-board cross-day RF noise shift elevated ML FPR (`43.4–45.3%` vs. rules `7.5%`, concentrated on held-out Day 1 vs. `0.0%` FPR on Day 2 Session 2), and `LIVING_STATIONARY` (`28.8%` ML, `36/52 s` missed) confirmed the physical sensor ceiling motivating future mmWave radar.

## [0.6.0] - 2027-01-01

### Added
- `data_pipeline/fusion_rules.py` & `tests/test_fusion_engine.py`: single-source-of-truth transparent rule-based multimodal fusion engine (`spec v1.0`, ordered rules `R0`–`R10`) handling LWT health weighting, qualitative `lighting_regime` (`PITCH_DARK` / `DIM` / `INDOOR_NORMAL` / `BRIGHT`), discrete `evidence_tier` (zero fabricated confidence %), explicit `supporting_modalities` / `conflicting_modalities`, router-anchored corridor bleed suppression, classic-ESP32 static drift quarantine, and `link_topology='peer_local'` concurrent multi-room support (`R1_MULTI_ROOM_LOCAL_CONCURRENT`).
- `firmware/experiments/11_peer_local_csi/11_peer_local_csi.ino` (`v0.1.0`) & `secrets.h.example`: unified dual-role same-channel ESP-NOW HT20 MCS0 OFDM peer CSI firmware (`csi02` Bathroom = `PEER_TX` @ `25 Hz`; `csi01` Bedroom = `PEER_RX` strictly MAC-filtered to `csi02` publishing `schema_version: "1.2"` + `link_topology: "peer_local"`).
- `vision/face_identity.py` & `vision/enroll_owner.py`: 100% local in-RAM multi-person (`≥ 3`) `"you"` vs. `"guest"` / `"unverified"` owner recognition using OpenCV native `FaceDetectorYN` (YuNet) & `FaceRecognizerSF` (SFace 128-D) with gitignored numeric `vision/models/owner_profile.json`, hands-free voice countdown enrollment (`--delay`, `--auto-rotate`, `--verify-after`, `--speak`), and zero raw images saved.
- `data_pipeline/label_session.py` & `tests/test_ground_truth_eval.py`: local ground-truth walk-test scenario labeler (`--guided --speak`, `--interactive`, `--load-jsonl`, `--eval`) storing session-isolated labels in gitignored `database/bronze/ground_truth_labels.jsonl` and DuckDB `bronze.ground_truth_labels` for leak-free Phase 7 splits.

### Changed
- `data_pipeline/schema.sql`, `data_pipeline/transform.sql` & `data_pipeline/build_medallion.py`: added `bronze.ground_truth_labels`, `link_topology` in `silver.csi_readings`, identity columns in `silver.vision_detections`, and 5 new Gold tables (`gold.fused_home_timeline`, `gold.fused_room_episodes`, `gold.fusion_ablation_summary`, `gold.fusion_eval_summary`, `gold.fusion_eval_by_scenario`); verified `100.0%` SQL-vs-Python parity across all timeline seconds.
- `vision/yolo_worker.py` & `tests/test_vision_worker.py`: upgraded to `schema_version: "1.1"` multi-person detection (`iou=0.7, max_det=50`) with automatic local owner profile loading (`owner_detected`, `guest_count`, `unverified_person_count`, `min_guests_implied`, `person_identities`).
- `dashboard/phase3_streamlit.py`: added Tab 7 (`7. Sensor Fusion & Ablation`) including ground-truth evaluation tables, added identity columns to Tab 5, clarified KPI label (`X/Y frames w/ person`), and fixed Tab 6 Plotly Fresnel map aspect collapse (`height=540`).
- `dashboard/csi_room_map_server.py`, `dashboard/csi_room_map.html` & `tests/test_realtime_room_map.py`: added live Phase 6 rule/tier/lighting/conflict badges, debounced polite screen-reader announcer, `forced-colors` fallback, live `YOU`/`G` label, `PEER_TX_ACTIVE` display for `csi02`, automatic baseline reset on topology switch, and dedicated `csi02 (TX) → csi01 (RX)` Fresnel oval rendering.
- `data_pipeline/csi_probe_worker.py` & `tests/test_csi_probe_worker.py`: automatically pauses redundant LAN UDP probes for `peer_local` ESP-NOW nodes (`41/41` repository unit tests passing).
- `PROJECT_STATUS.md` & `docs/hardware/hardware_inventory.md`: documented Phase 6 hardware validation, `11_peer_local_csi` `v0.1.0`, tripod `--rotate 180` owner enrollment, and `walk_20270101_155932` evaluation metrics.

### Verified (Hardware)
- **Phase 6 Multimodal Fusion, `peer_local` ESP-NOW CSI & Owner Vision hardware-validated (`2027-01-01`):**
  - Enrolled `6/6` poses for `cam01` on tripod (`--rotate 180`, `face_score=0.868–0.928`) and verified live `"you"` recognition (`conf=0.90–0.93`, `sim=0.7069`).
  - Flashed & boot-provenance verified `11_peer_local_csi` `v0.1.0` (`GIT_SHA: ecdba1f-dirty`) on `csi02` (`PEER_TX`, `25.0 Hz`, `enq_err=0`) and `csi01` (`PEER_RX`, `77,129` real 52-subcarrier LLTF frames, `0` `fwi_frames`, `0` drops, `-52.0 dBm` doorway baseline, `-15.8 dB` body shadow / `instant_z = 16.18` on crossing).
  - Ran live 6-scenario hands-free 4-board walk-test (`walk_20270101_155932`, `108` labeled seconds in `database/home_guardian.duckdb`, `55,606` Bronze rows, `0` malformed): `fused_rule_baseline` achieved **F1 `75.5%`** (Precision `93.4%`, Recall `63.3%`, Room Acc `63.3%`, `0` conflicts), beating every single modality (`pir_only` `67.6%`, `vision_only` `43.5%`, `ultrasonic_only` `14.4%`, `csi_only` `12.2%`), with **`0.0%` (`0/72 s`) Living Room / near-router bleed** into `peer_local` CSI (down from `63.5%` under `router_anchored`) and `0` false alarms across all `13/13` settled `EMPTY_QUIET` seconds.

## [0.5.0] - 2026-12-31

### Added
- `firmware/experiments/10_wifi_csi_mqtt/10_wifi_csi_mqtt.ino` (`v0.1.0`) & `secrets.h.example`: unified wireless Wi-Fi CSI-over-MQTT firmware compiling cleanly for both `YD-ESP32-S3` (`csi01`, `bedroom`) and `Adafruit Feather ESP32 V2` (`csi02`, `bathroom`) via compile-time macros (`NODE_DEVICE_ID`, `NODE_LOCATION`, `TARGET_FQBN`, `BUILD_GIT_SHA`), with Core-0/Core-1 spinlock-guarded 16-slot static CSI ring buffer, BSSID filter, `WIFI_PS_NONE`, 52-subcarrier AGC normalization, on-device dual-delta (`instant_delta`/`peak` + calm-air adaptive `static_delta`/`peak`), 3-band spectrum (`band_low`, `band_mid`, `band_high`, `subcarrier_std`), ms-precision UTC NTP (`gettimeofday()`), LAN UDP probe listener (`:3333`), and retained QoS-1 MQTT LWT.
- `data_pipeline/csi_probe_worker.py` & `tests/test_csi_probe_worker.py`: auto-discovering private-LAN-only 25 Hz staggered UDP probe worker that discovers online `role="wifi_csi"` nodes via retained MQTT `/status` and pauses/resumes automatically on LWT `"offline"`/`"online"`.
- `data_pipeline/transform.sql` & `data_pipeline/build_medallion.py`: added `silver.csi_readings` (3-sample median, trailing 35th-percentile quiet baseline, unclipped MAD robust z-scores, 1 s hysteresis, `CSI × RSSI` geometry tagging), `gold.csi_activity_1m`, and whole-home `gold.room_presence_1m`; enriched `gold.occupancy_sessions` & `gold.zone_transitions` with `'wifi_csi'` in `evidence_sources` and extended `gold.device_health_hourly` with CSI RF frame/drop metrics.
- `dashboard/csi_room_map_server.py`, `dashboard/csi_room_map.html` & `tests/test_realtime_room_map.py`: sub-second (`~250 ms`) 4 Hz MQTT-to-SSE real-time multi-room Fresnel CSI dashboard (`http://127.0.0.1:8769/`) with draggable floorplan nodes, Shared-Router-Apex & Living Room `sensor01` PIR disambiguation, live `instant_z`/`static_z`/RSSI sparklines, chronological event log, and `dark-mode`/`prefers-reduced-motion` compliance.
- `dashboard/phase3_streamlit.py`: added Tab 6 (`6. Wi-Fi CSI Room Map`) with interactive Plotly Fresnel floorplan, synced z-score/RSSI/3-band charts, and whole-home room presence heatmap; upgraded Tab 4 to display all rooms/nodes together.

### Changed
- `docs/hardware/hardware_inventory.md` & `PROJECT_STATUS.md`: recorded silicon-verified hardware details for 2nd `YD-ESP32-S3` (`csi01`, MAC `ec:d6:1b:24:d0:b4`, `/dev/cu.usbmodem5D4F0841461`) and `Adafruit Feather ESP32 V2` (`csi02`, `ESP32-PICO-V3-02 rev v3.1`, MAC `8c:94:df:2e:e4:e4`, `/dev/cu.usbserial-5B8E6154051`, `UploadSpeed=460800`).
- `tests/test_medallion_pipeline.py`: added `test_phase5_wifi_csi_silver_geometry_and_multimodal_gold` (`21/21` repository unit tests passing).

### Verified (Hardware)
- **Phase 5 Multi-Node Wireless Wi-Fi CSI Room Map hardware-validated (`2026-12-31`):** Verified all 4 ESP32 boards simultaneously online across 3 rooms (`livingroom`: `sensor01` + `cam01`; `bedroom`: `csi01`; `bathroom`: `csi02`) over local Mosquitto (`192.168.0.24:1883`) into `database/home_guardian.duckdb` (`36,514` Bronze rows, `0` malformed, `25,392` Silver CSI rows across `168,719` real 52-subcarrier LLTF frames with `0` dropped frames: `csi02` `108,218` frames / `-54.1 dBm` / peak `instant_z = 12.55` & `csi01` `60,501` frames / `-38.5 dBm` / peak `instant_z = 8.90`); validated live LWT offline probe-pause/auto-resume; documented router-anchored 1-D Fresnel corridor ambiguity and tuned `STATIONARY_PRESENCE` floor (`static_delta >= 0.14`, `static_z >= 3.5`) for classic ESP32 quiet drift.

## [0.4.0] - 2026-12-30

### Added
- `firmware/experiments/09_cam_snapshot/09_cam_snapshot.ino` (`v0.1.1`) & `secrets.h.example`: local-LAN-only on-demand JPEG snapshot server (`/health`, `/capture`) for Freenove ESP32-S3 WROOM CAM (`N8R8` 8 MB Flash + 8 MB OPI PSRAM) with full boot provenance banner, auto-detection/fallback to `RGB565` + software `frame2jpg` for non-HW-JPEG sensors (`GC0308` PID `0x009b`), `GPIO 2` privacy indicator LED, UTC NTP sync, and retained MQTT LWT (`home/livingroom/cam01/status`).
- `vision/yolo_worker.py` & `tests/test_vision_worker.py`: 100% local, zero-disk-image event-triggered YOLO worker subscribing to local Mosquitto triggers (`PIR_MOTION_START`, analog-verified `SOUND_EVENT`, `LIGHT_CHANGE`, `ULTRASONIC_STEP`, and manual `/trigger`), auto-discovering `cam01` LAN URL, enforcing LAN-only HTTP fetches, supporting `--rotate {0,90,180,270}` in-RAM rotation, running `yolo11n.pt` on Apple Silicon MPS (`~23 ms` warm inference), and publishing structured JSON (counts, confidence, normalized centroids, latencies) to `home/livingroom/cam01/vision`.
- `data_pipeline/transform.sql` & `data_pipeline/build_medallion.py`: added `silver.vision_detections` and `gold.vision_trigger_accuracy`; enriched `gold.occupancy_sessions` and `gold.zone_transitions` with bounded temporal joins (`[-2 s, +10 s]`) appending `'cam_yolo'` to `evidence_sources`.
- `dashboard/phase3_streamlit.py`: added Tab 5 (`5. Vision Verification (YOLO)`) with trigger-accuracy chart, privacy-safe normalized person centroid map, latency KPIs, and multi-node Tab 4 LWT health (`sensor01` + `cam01`).

### Changed
- `.gitignore`: added `vision/models/`, `*.pt`, and `*.onnx` so local model weights never enter Git.
- `requirements.txt`: added `requests`, `pillow`, and `ultralytics` for Phase 4 local vision inference.
- `docs/hardware/hardware_inventory.md`: updated Freenove ESP32-S3 WROOM CAM with silicon-verified `N8R8` (8 MB Flash + 8 MB OPI PSRAM), `GC0308` (`PID=0x009b`) sensor, and verified FQBN.
- `tests/test_medallion_pipeline.py`: added `test_phase4_vision_detections_and_cam_yolo_gold_enrichment` (`12/12` repository unit tests passing).

### Verified (Hardware)
- **Phase 4 Dual-Board Event-Triggered Vision hardware-validated (`2026-12-30`):** Validated `09_cam_snapshot` `v0.1.1` on `/dev/cu.usbmodem5D2F0830241` (`N8R8`, `GC0308` `0x009b`, LAN `192.168.0.179`) triggered live over Mosquitto by Board #1 (`sensor01` `v0.1.1`) across `49` snapshots (`35` `PIR_MOTION_START`, `11` `LIGHT_CHANGE`, `3` `ULTRASONIC_STEP`); confirmed Apple Silicon MPS `yolo11n` inference at `15.4–33.5 ms` (`~276 ms` ESP32-S3 capture + SW JPEG encode, `~388–555 ms` end-to-end), diagnosed 90° vertical PCB sensor rotation (`--rotate 270`) and narrow `GC0308` FoV vs. wide PIR dome, and verified live 4-modality Gold corroboration (`['pir', 'ultrasonic', 'lux', 'cam_yolo']` in `gold.occupancy_sessions` and `['pir', 'ultrasonic', 'cam_yolo']` in `gold.zone_transitions`) in `database/home_guardian.duckdb` (`7,150` Bronze rows, `0` malformed).

## [0.3.0] - 2026-12-28

### Added
- `requirements.txt`: reproducible local Phase 3 Python dependencies (`duckdb`, `paho-mqtt`, `streamlit`, `pandas`, `plotly`).
- `data_pipeline/schema.sql` & `data_pipeline/transform.sql`: 100% local-first DuckDB Medallion architecture (`bronze.mqtt_raw`, `silver.malformed_raw`, `silver.device_status`, `silver.sensor_readings`, `gold.activity_1m`, `gold.occupancy_sessions`, `gold.zone_transitions`, `gold.false_alarm_breakdown`, `gold.device_health_hourly`) with step-aware + PIR-corroborated ultrasonic filtering and multi-node `(location, device_id, event_ts)` schema design.
- `data_pipeline/bronze_ingestor.py` & `data_pipeline/build_medallion.py`: idempotent JSONL backfill + live `paho-mqtt` subscriber with short-lived batched DuckDB commits (`3 s` flush, `15 s` Silver/Gold rebuild) and CLI quality reporting.
- `dashboard/phase3_streamlit.py`: 4-tab local Streamlit analytics dashboard (`http://127.0.0.1:8501/`).
- `tests/test_medallion_pipeline.py`: automated `unittest` suite validating Bronze idempotency, pre-NTP fallback, all 4 ultrasonic filter tags (`SPIKE_FILTERED`, `FAST_CROSSING`, `STEP_ENTER`, `STEP_DEPART`), stuck-`sound_do` vs. real clap isolation, and Gold rollups.

### Changed
- `firmware/experiments/07_multisensor_mqtt/07_multisensor_mqtt.ino` (`v0.1.0` → `v0.1.1`): added 1-second analog peak-hold (`telemetrySoundPeakP2p`) so 1 Hz telemetry never drops brief claps, removed stuck `sound_do` from the `SOUND_EVENT` trigger (retaining raw `sound_do` in JSON for Silver diagnostics), and calibrated `SOUND_EVENT_P2P_THRESH` to `80` from real quiet-room captures (`p50=5, p95=10, p99=34`).

### Verified (Hardware)
- **Phase 3 DuckDB Medallion + Streamlit live-validated (`2026-12-28`):** Backfilled 4,588 real MQTT packets + validated live `v0.1.1` ingestion into `database/home_guardian.duckdb`; Silver isolated 2,346 stuck-`sound_do` false alarms vs. 12 real claps, cleaned 81 uncorroborated ultrasonic spikes, and preserved 428 real step transitions + 51 PIR-corroborated fast crossings; Streamlit dashboard live on `http://127.0.0.1:8501/`; all 5 repository unit tests pass.
- **Phase 2 LWT unplug test & `07_multisensor_mqtt` `v0.1.1` hardware-validated (`2026-12-28`):** Verified retained `"status":"offline"` LWT publish exactly `23 s` after abrupt USB power loss (`1.5 × 15 s` keepAlive); verified `v0.1.1` Serial boot provenance banner (`GIT_SHA: f285417-dirty`, `BUILT: Dec 28 2026 15:21:17`), zero quiet-air `SOUND_EVENT` spam, and instant single-clap response.
- `firmware/experiments/08_wifi_csi_probe/08_wifi_csi_probe.ino` (`v0.1.0`) & `secrets.h.example`: real 52-subcarrier IEEE 802.11 LLTF Wi-Fi CSI capture (BSSID-filtered, `WIFI_PS_NONE`, AGC-normalized) alongside `PIR` (`GPIO 4`).
- `dashboard/csi_monitor_server.py` & `dashboard/csi_monitor.html`: live 30 Hz UDP probe + 52-subcarrier CSI spectrum, waterfall heatmap, and CSI-vs-RSSI-vs-PIR comparison dashboard (`http://127.0.0.1:8768/`) with Pause/Resume & baseline calibration.
- `dashboard/mqtt_monitor_server.py` & `dashboard/mqtt_monitor.html`: Phase 2 live wireless MQTT activity & LWT dashboard (`http://127.0.0.1:8767/`).
- `mqtt/mosquitto.conf`: local-first LAN Mosquitto broker config (`listener 1883 0.0.0.0`, `persistence false`, verbose logging).
- `firmware/experiments/07_multisensor_mqtt/07_multisensor_mqtt.ino` (`v0.1.0`) & `secrets.h.example`: full 4-sensor telemetry + event streaming over Wi-Fi/MQTT with UTC NTP timestamps, RSSI, 1024 B packet buffer, and retained Last Will & Testament (`online`/`offline`).
- `firmware/experiments/06_wifi_ntp/06_wifi_ntp.ino` (`v0.1.0`) & `secrets.h.example`: non-blocking Wi-Fi station + RSSI + UTC NTP sync + `ADC1_CH9` (`GPIO 10`) coexistence test sketch with full provenance banner.
- `firmware/experiments/05_multisensor/05_multisensor.ino` (`v0.1.2`): full 4-sensor non-blocking integration (`PIR` ISR on `GPIO 4`, `HC-SR04 / RCWL-9603D` median-filtered distance on `GPIO 5/6`, `GY-302 BH1750` I²C `0x23` on `GPIO 8/9` with auto-recovery, `KY-037`/`KY-038` mic on `GPIO 10` `ADC1_CH9` + `GPIO 7` `DO`) emitting Phase-2-ready JSON telemetry and event streams.
- `firmware/experiments/00_diagnostics/00_diagnostics.ino` (`v0.1.0`): ESP32-based rail voltmeter + I²C scanner + ultrasonic/mic/PIR wiring diagnostic sketch.
- `dashboard/lesson5_monitor.html` and `dashboard/lesson5_monitor_server.py`: live multisensor SSE dashboard on `http://127.0.0.1:8765/` with wall-clock `HH:MM:SS` chart timestamps, hover crosshair, and `received_at` JSONL recording.
- `docs/wiring/05_multisensor_breadboard.html`: interactive single-breadboard top-row wiring diagram.
- `dashboard/serial_monitor.py`: zero-dependency localhost web monitor board for Lesson 1 (`unittest` coverage in `tests/test_serial_monitor.py`).

### Verified (Hardware)
- **Wi-Fi CSI preview hardware-validated (`2026-12-27`):** `08_wifi_csi_probe` `v0.1.0` flashed to `/dev/cu.usbmodem5D610967321`; verified live 52-subcarrier LLTF CSI frames (`ch=1`, `rssi=-27 dBm`, `nf=-97 dBm`, `fwi=0`, ~14–20 Hz via 30 Hz Mac UDP probe) showing clear frequency-selective multipath interference while coarse RSSI stayed flat at `-27 dBm`.
- **Phase 2 Lesson 3 live MQTT validated (`2026-12-27`):** `07_multisensor_mqtt` `v0.1.0` (`GIT_SHA: 326772d-dirty`) flashed to `/dev/cu.usbmodem5D610967321` and validated streaming live JSON `v1.1` packets wirelessly over Wi-Fi to Mosquitto `192.168.0.24:1883` (`status` retained `"online"`, `telemetry` at 1 Hz in `STATE: MONITORING` with UTC NTP & RSSI `-33 dBm`, `event` triggers). Noted `KY-037`/`KY-038` trimmer pot set slightly past threshold (`sound_do: true` at `sound_level_raw: 4`).
- **Phase 2 Lesson 1 complete (`2026-12-27`):** `06_wifi_ntp` `v0.1.0` (`GIT_SHA: 326772d-dirty`, `BUILT: Dec 27 2026 16:31:32`) flashed and hardware-validated on `/dev/cu.usbmodem5D610967321`: recovered cleanly from initial router association refusal via non-blocking reconnect, connected at `192.168.0.170` (`-31` to `-34 dBm`), synced UTC wall clock via NTP (`2026-12-27T09:12:27Z`), and maintained steady `mic_adc1_raw` (`283–286`) on `GPIO 10` (`ADC1_CH9`) with `272,956 B` free heap.
- **Phase 1 Lesson 5 complete (`2026-12-27`):** `05_multisensor` `v0.1.2` compiled, flashed (`esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default`, `COM` port `/dev/cu.usbmodem5D610967321`), and hardware-validated with all 4 sensors streaming simultaneously (`STATE: MONITORING`) on a replacement breadboard (previous breadboard had a dead `+` rail clip).
- Confirmed `HC-SR04 / RCWL-9603D` (`M1=0 M2=0`) operates cleanly on 3.3V (`+` rail) with no voltage divider required.
- Confirmed `MIC_AO` on `GPIO 10` (`ADC1_CH9`) for top-row breadboard compatibility and 100% Wi-Fi safety in Phase 2.
- Confirmed `Adafruit Feather ESP32 V2` (with STEMMA QT I²C cable) from hardware photo.
- Recorded baseline sensor behavior: PIR highly sensitive to motion (blind to stationary people), HC-SR04 jumps high on fast/angled motion (filter in Phase 3), BH1750 steady lux baseline with clean shadow/light response, KY-037/038 low sensitivity without AGC (needs lower `SOUND_EVENT_P2P_THRESH`).

### Planned
- **Phase 2 — IoT Networking (Local-First):** Wi-Fi station + RSSI + NTP sync, local Mosquitto MQTT broker on macOS, JSON telemetry over MQTT with Last Will & Testament (LWT).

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
