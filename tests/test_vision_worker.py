"""Unit tests for Phase 4 Event-Triggered Local YOLO Worker (zero hardware/network required)."""

from __future__ import annotations

import pathlib
import sys
import unittest

REPO_ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from PIL import Image
import tempfile

from vision.enroll_owner import is_real_clap_payload
from vision.face_identity import (
    FaceObservation,
    OwnerProfile,
    assign_person_identities,
    summarize_identities,
)
from vision.yolo_worker import (
    DetectionItem,
    TriggerGate,
    TriggerRequest,
    apply_rotation,
    build_vision_payload,
    is_local_lan_url,
    parse_camera_status,
)


class TestVisionWorkerLogic(unittest.TestCase):
    def test_lan_url_guard_allows_private_and_blocks_public(self) -> None:
        self.assertTrue(is_local_lan_url("http://192.168.0.179/capture"))
        self.assertTrue(is_local_lan_url("http://10.0.0.42/capture"))
        self.assertTrue(is_local_lan_url("http://127.0.0.1:8080/capture"))
        self.assertFalse(is_local_lan_url("https://192.168.0.179/capture"))
        self.assertFalse(is_local_lan_url("http://8.8.8.8/capture"))
        self.assertFalse(is_local_lan_url("http://example.com/capture"))

    def test_parse_camera_status_online_and_lwt_offline(self) -> None:
        online = parse_camera_status(
            "home/livingroom/cam01/status",
            {
                "device_id": "cam01",
                "location": "livingroom",
                "status": "online",
                "ip": "192.168.0.179",
                "capture_url": "http://192.168.0.179/capture",
                "sensor": "GC0308",
                "pixel_mode": "RGB565_SW_JPEG",
            },
        )
        self.assertIsNotNone(online)
        assert online is not None
        self.assertTrue(online.online)
        self.assertEqual(online.capture_url, "http://192.168.0.179/capture")
        self.assertEqual(online.sensor, "GC0308")

        offline = parse_camera_status(
            "home/livingroom/cam01/status",
            {"device_id": "cam01", "location": "livingroom", "status": "offline"},
        )
        self.assertIsNotNone(offline)
        assert offline is not None
        self.assertFalse(offline.online)

        with self.assertRaises(ValueError):
            parse_camera_status(
                "home/livingroom/cam01/status",
                {
                    "device_id": "cam01",
                    "location": "livingroom",
                    "status": "online",
                    "capture_url": "http://1.2.3.4/capture",
                },
            )

    def test_trigger_gate_cooldown_and_false_sound_guard(self) -> None:
        gate = TriggerGate(location="livingroom", cam_device_id="cam01", cooldown_s=5.0)

        # Stuck sound_do false alarm (v0.1.0 with AO=5) must NOT trigger camera
        self.assertIsNone(
            gate.evaluate(
                "home/livingroom/sensor01/event",
                {
                    "device_id": "sensor01",
                    "location": "livingroom",
                    "state": "MONITORING",
                    "event": "SOUND_EVENT",
                    "sound_level_raw": 5,
                },
                now_mono=100.0,
            )
        )

        # Real PIR start triggers cleanly
        req1 = gate.evaluate(
            "home/livingroom/sensor01/event",
            {
                "device_id": "sensor01",
                "location": "livingroom",
                "state": "MONITORING",
                "event": "PIR_MOTION_START",
                "utc_iso8601": "2026-12-30T01:00:00Z",
            },
            now_mono=100.0,
        )
        self.assertIsNotNone(req1)
        assert req1 is not None
        self.assertEqual(req1.event, "PIR_MOTION_START")
        self.assertEqual(req1.source_device, "sensor01")
        gate.record_fired("livingroom", now_mono=100.0)

        # 0.3 s later a real clap is suppressed by 5 s cooldown
        self.assertIsNone(
            gate.evaluate(
                "home/livingroom/sensor01/event",
                {
                    "device_id": "sensor01",
                    "location": "livingroom",
                    "state": "MONITORING",
                    "event": "SOUND_EVENT",
                    "sound_level_raw": 140,
                },
                now_mono=100.3,
            )
        )

        # 5.5 s later a real clap triggers again
        req2 = gate.evaluate(
            "home/livingroom/sensor01/event",
            {
                "device_id": "sensor01",
                "location": "livingroom",
                "state": "MONITORING",
                "event": "SOUND_EVENT",
                "sound_level_raw": 140,
            },
            now_mono=105.5,
        )
        self.assertIsNotNone(req2)
        assert req2 is not None
        self.assertEqual(req2.event, "SOUND_EVENT")

    def test_trigger_gate_ultrasonic_step_entry(self) -> None:
        gate = TriggerGate(location="livingroom", cam_device_id="cam01", cooldown_s=5.0)

        # Baseline wall distance at 230 cm
        self.assertIsNone(
            gate.evaluate(
                "home/livingroom/sensor01/telemetry",
                {"device_id": "sensor01", "location": "livingroom", "distance_cm": 230.0, "pir": False},
                now_mono=10.0,
            )
        )
        # Step enter to 70 cm triggers ULTRASONIC_STEP even if PIR hasn't fired yet
        req = gate.evaluate(
            "home/livingroom/sensor01/telemetry",
            {"device_id": "sensor01", "location": "livingroom", "distance_cm": 70.0, "pir": False},
            now_mono=11.0,
        )
        self.assertIsNotNone(req)
        assert req is not None
        self.assertEqual(req.event, "ULTRASONIC_STEP")

    def test_build_vision_payload_structure(self) -> None:
        trigger = TriggerRequest(
            location="livingroom",
            source_device="sensor01",
            event="PIR_MOTION_START",
            trigger_ts="2026-12-30T01:00:00Z",
        )
        detections = [
            DetectionItem(label="person", class_id=0, conf=0.87421, cx=0.51, cy=0.62, w=0.30, h=0.55),
            DetectionItem(label="chair", class_id=56, conf=0.612, cx=0.22, cy=0.70, w=0.20, h=0.30),
        ]
        payload = build_vision_payload(
            device_id="cam01",
            location="livingroom",
            sequence_id=3,
            trigger=trigger,
            camera_sensor="GC0308",
            image_size=(640, 480),
            jpeg_bytes=18018,
            camera_capture_ms=269,
            http_fetch_ms=295.44,
            inference_ms=24.16,
            total_latency_ms=320.1,
            model_name="yolo11n.pt",
            device_backend="mps",
            conf_threshold=0.35,
            detections=detections,
        )
        self.assertEqual(payload["msg_type"], "vision_detection")
        self.assertTrue(payload["person_detected"])
        self.assertEqual(payload["person_count"], 1)
        self.assertEqual(payload["object_count"], 2)
        self.assertAlmostEqual(payload["max_person_conf"], 0.8742)
        self.assertEqual(payload["detected_classes"], ["chair", "person"])
        self.assertEqual(len(payload["detections"]), 2)
        self.assertEqual(payload["detections"][0]["class"], "person")

    def test_apply_rotation_clockwise_moves_right_edge_to_top_at_270(self) -> None:
        img = Image.new("RGB", (6, 4), color=(0, 0, 0))
        # Mark right-middle pixel (x=5, y=1) bright red (ceiling on right side)
        img.putpixel((5, 1), (255, 0, 0))
        rot270 = apply_rotation(img, 270)  # 90 deg CCW -> right edge becomes top edge (y=0)
        self.assertEqual(rot270.size, (4, 6))
        self.assertEqual(rot270.getpixel((1, 0)), (255, 0, 0))

        rot90 = apply_rotation(img, 90)
        self.assertEqual(rot90.size, (4, 6))
        self.assertEqual(apply_rotation(img, 180).size, (6, 4))
        with self.assertRaises(ValueError):
            apply_rotation(img, 45)

    def test_multi_person_3plus_owner_vs_guest_and_back_turned_honesty(self) -> None:
        # Scenario A: 4 people in one frame (2 above threshold, 1 non-owner face, 1 back turned)
        # -> ONLY highest similarity gets "you"; runner-up, non-owner, and back-turned all get "guest"!
        obs = [
            FaceObservation(face_detected=True, owner_similarity=0.41),   # runner-up -> guest
            FaceObservation(face_detected=True, owner_similarity=0.72),   # best match -> you
            FaceObservation(face_detected=True, owner_similarity=0.14),   # guest face -> guest
            FaceObservation(face_detected=False, owner_similarity=None),  # back turned while you present -> guest
        ]
        res = assign_person_identities(obs, owner_enrolled=True, owner_threshold=0.38)
        self.assertEqual([r.identity for r in res], ["guest", "you", "guest", "guest"])
        self.assertEqual(res[1].identity_reason, "face_match")
        self.assertEqual(res[3].identity_reason, "other_person_while_owner_present")

        summary = summarize_identities(res, identity_enabled=True)
        self.assertTrue(summary["owner_detected"])
        self.assertEqual(summary["guest_count"], 3)
        self.assertEqual(summary["unverified_person_count"], 0)
        self.assertEqual(summary["min_guests_implied"], 3)
        self.assertAlmostEqual(summary["owner_max_similarity"], 0.72)

        # Scenario B: 3 people all facing away (owner NOT confirmed) -> stay "unverified", min_guests_implied=2
        obs_away = [
            FaceObservation(face_detected=False),
            FaceObservation(face_detected=False),
            FaceObservation(face_detected=False),
        ]
        res_away = assign_person_identities(obs_away, owner_enrolled=True, owner_threshold=0.38)
        self.assertEqual([r.identity for r in res_away], ["unverified", "unverified", "unverified"])
        sum_away = summarize_identities(res_away, identity_enabled=True)
        self.assertFalse(sum_away["owner_detected"])
        self.assertEqual(sum_away["guest_count"], 0)
        self.assertEqual(sum_away["unverified_person_count"], 3)
        self.assertEqual(sum_away["min_guests_implied"], 2)

        # Scenario C: No owner enrolled yet -> all "unverified" with no_owner_profile
        res_none = assign_person_identities(
            [FaceObservation(face_detected=True, owner_similarity=0.9)],
            owner_enrolled=False,
        )
        self.assertEqual(res_none[0].identity, "unverified")
        self.assertEqual(res_none[0].identity_reason, "no_owner_profile")

    def test_owner_profile_roundtrip_and_3person_vision_payload(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            prof_path = pathlib.Path(tmp) / "owner_profile.json"
            prof = OwnerProfile.from_embeddings(
                [[3.0, 4.0, 0.0], [1.0, 0.0, 0.0]],
                cosine_threshold=0.38,
            )
            prof.save(prof_path)
            loaded = OwnerProfile.load(prof_path)
            self.assertEqual(loaded.label, "you")
            self.assertEqual(loaded.sample_count, 2)
            # Cosine similarity with identical direction [6, 8, 0] is ~1.0; orthogonal [0, 0, 1] is 0.0
            self.assertAlmostEqual(loaded.max_cosine_similarity([6.0, 8.0, 0.0]), 1.0, places=4)
            self.assertAlmostEqual(loaded.max_cosine_similarity([0.0, 0.0, 1.0]), 0.0, places=4)

        trigger = TriggerRequest(
            location="livingroom",
            source_device="sensor01",
            event="PIR_MOTION_START",
            trigger_ts="2027-01-01T03:00:00Z",
        )
        dets = [
            DetectionItem("person", 0, 0.91, 0.25, 0.55, 0.22, 0.65, "you", "face_match", True, 0.68),
            DetectionItem("person", 0, 0.85, 0.52, 0.56, 0.21, 0.62, "guest", "face_non_owner", True, 0.12),
            DetectionItem(
                "person",
                0,
                0.79,
                0.80,
                0.58,
                0.20,
                0.60,
                "guest",
                "other_person_while_owner_present",
                False,
                None,
            ),
        ]
        payload = build_vision_payload(
            device_id="cam01",
            location="livingroom",
            sequence_id=7,
            trigger=trigger,
            camera_sensor="GC0308",
            image_size=(480, 640),
            jpeg_bytes=21000,
            camera_capture_ms=265,
            http_fetch_ms=310.0,
            inference_ms=34.0,
            total_latency_ms=350.0,
            model_name="yolo11n.pt",
            device_backend="mps",
            conf_threshold=0.35,
            detections=dets,
            identity_enabled=True,
        )
        self.assertEqual(payload["person_count"], 3)
        self.assertTrue(payload["owner_detected"])
        self.assertEqual(payload["guest_count"], 2)
        self.assertEqual(payload["unverified_person_count"], 0)
        self.assertEqual(payload["person_identities"], ["you", "guest", "guest"])
        self.assertEqual(payload["detections"][0]["identity"], "you")
        self.assertEqual(payload["detections"][1]["identity"], "guest")

    def test_hands_free_clap_payload_filter(self) -> None:
        self.assertTrue(is_real_clap_payload({"state": "MONITORING", "sound_level_raw": 140}))
        self.assertFalse(is_real_clap_payload({"state": "MONITORING", "sound_level_raw": 12}))
        self.assertFalse(is_real_clap_payload({"state": "WARMUP", "sound_level_raw": 400}))
        self.assertFalse(is_real_clap_payload({"state": "MONITORING", "sound_level_raw": None}))

    def test_three_band_identity_guard_prevents_false_guest_on_borderline_or_blurry_faces(self) -> None:
        # Borderline angled/dim owner (sim=0.31 in [0.18, 0.38)) -> unverified, NOT guest
        res_borderline = assign_person_identities(
            [FaceObservation(face_detected=True, owner_similarity=0.31, face_score=0.88)],
            owner_enrolled=True,
            owner_threshold=0.38,
        )
        self.assertEqual(res_borderline[0].identity, "unverified")
        self.assertEqual(res_borderline[0].identity_reason, "ambiguous_face_match")

        # Blurry / motion-smeared solo face (face_score=0.65 < 0.75) -> unverified, NOT guest
        res_blurry = assign_person_identities(
            [FaceObservation(face_detected=True, owner_similarity=0.10, face_score=0.65)],
            owner_enrolled=True,
            owner_threshold=0.38,
        )
        self.assertEqual(res_blurry[0].identity, "unverified")
        self.assertEqual(res_blurry[0].identity_reason, "low_quality_face")

        # Clear frontal stranger (face_score=0.88 >= 0.75 and sim=0.09 < 0.18) -> guest
        res_guest = assign_person_identities(
            [FaceObservation(face_detected=True, owner_similarity=0.09, face_score=0.88)],
            owner_enrolled=True,
            owner_threshold=0.38,
        )
        self.assertEqual(res_guest[0].identity, "guest")
        self.assertEqual(res_guest[0].identity_reason, "face_non_owner")

        # Clear frontal owner match (sim=0.52 >= 0.38) -> you
        res_you = assign_person_identities(
            [FaceObservation(face_detected=True, owner_similarity=0.52, face_score=0.88)],
            owner_enrolled=True,
            owner_threshold=0.38,
        )
        self.assertEqual(res_you[0].identity, "you")
        self.assertEqual(res_you[0].identity_reason, "face_match")


if __name__ == "__main__":
    unittest.main()
