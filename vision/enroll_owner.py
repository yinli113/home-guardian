#!/usr/bin/env python3
"""TillYes Home Guardian — 100% Local Privacy-First Owner ("you") Enrollment & Rotation Check.

Captures a few on-demand frames from cam01 over your local LAN strictly in RAM,
computes 128-D SFace face embeddings using OpenCV (YuNet + SFace), immediately
discards all raw pixels, and saves ONLY numeric embedding vectors to gitignored:
    vision/models/owner_profile.json

Guests never need enrollment — anyone else detected alongside or without you
is automatically classified as "guest" (or "unverified" if their face isn't visible
and you aren't confirmed in the same frame).

Usage:
  # 1) Auto-detect upright tripod rotation (0 / 90 / 180 / 270 deg) in 1 frame:
  .venv/bin/python vision/enroll_owner.py --check-rotation

  # 2) Enroll "you" (6 frames spaced 1.5 s apart; look toward cam01, slight left/right):
  .venv/bin/python vision/enroll_owner.py --rotate 270 --samples 6

  # 3) Verify live multi-person ("you" / "guest" / "unverified") classification:
  .venv/bin/python vision/enroll_owner.py --rotate 270 --verify
"""

from __future__ import annotations

import argparse
import json
import pathlib
import shutil
import subprocess
import sys
import threading
import time
from typing import Any

import numpy as np
import paho.mqtt.client as mqtt

REPO_ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from vision.face_identity import (  # noqa: E402
    DEFAULT_OWNER_COSINE_THRESHOLD,
    DEFAULT_OWNER_PROFILE_PATH,
    OpenCvFaceIdentityMatcher,
    OwnerProfile,
    ensure_opencv_face_models,
    summarize_identities,
)
from vision.yolo_worker import (  # noqa: E402
    DEFAULT_MODEL_PATH,
    UltralyticsYoloDetector,
    apply_rotation,
    fetch_snapshot_in_memory,
    is_local_lan_url,
    parse_camera_status,
)


def discover_camera_url(
    *,
    broker: str,
    port: int,
    location: str,
    cam_id: str,
    timeout_s: float = 3.5,
) -> str | None:
    """Read retained home/<location>/<cam_id>/status from local Mosquitto to find LAN /capture URL."""
    found: dict[str, str | None] = {"url": None}
    ev = threading.Event()
    topic_target = f"home/{location}/{cam_id}/status"

    cli = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"tillyes-enroll-{cam_id}",
    )

    def on_connect(c: mqtt.Client, _ud: Any, _fl: Any, _rc: Any, _props: Any = None) -> None:
        c.subscribe(topic_target, qos=0)

    def on_message(_c: mqtt.Client, _ud: Any, msg: mqtt.MQTTMessage) -> None:
        try:
            payload = json.loads(msg.payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return
        if not isinstance(payload, dict):
            return
        try:
            ep = parse_camera_status(msg.topic, payload)
        except ValueError:
            return
        if ep is not None and ep.online and ep.capture_url:
            found["url"] = ep.capture_url
            ev.set()

    cli.on_connect = on_connect
    cli.on_message = on_message
    cli.connect(broker, port, keepalive=15)
    cli.loop_start()
    try:
        ev.wait(timeout=timeout_s)
    finally:
        cli.loop_stop()
        cli.disconnect()
    return found["url"]


def speak_cue(text: str, *, enabled: bool) -> None:
    """Print status and optionally speak it aloud on macOS so you can stand away from the keyboard."""
    print(f"[VOICE] {text}", flush=True)
    if not enabled:
        return
    say_bin = shutil.which("say")
    if say_bin:
        subprocess.run([say_bin, text], check=False)


def is_real_clap_payload(payload: dict[str, Any], *, min_sound_p2p: int = 80) -> bool:
    """Return True if a sensor01 MQTT payload carries a real analog clap (AO >= 80)."""
    if str(payload.get("state") or "MONITORING").upper() == "WARMUP":
        return False
    raw = payload.get("sound_level_raw")
    if raw is None:
        return False
    try:
        return int(raw) >= min_sound_p2p
    except (TypeError, ValueError):
        return False


def wait_for_clap(
    *,
    broker: str,
    port: int,
    location: str,
    sensor_id: str = "sensor01",
    min_sound_p2p: int = 80,
    timeout_s: float = 90.0,
) -> int | None:
    """Wait hands-free for a real clap (AO >= 80) on sensor01 via local Mosquitto."""
    clap_peak: dict[str, int | None] = {"val": None}
    ev = threading.Event()
    topics = [
        f"home/{location}/{sensor_id}/event",
        f"home/{location}/{sensor_id}/telemetry",
    ]

    cli = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"tillyes-clap-wait-{sensor_id}",
    )

    def on_connect(c: mqtt.Client, _ud: Any, _fl: Any, _rc: Any, _props: Any = None) -> None:
        for t in topics:
            c.subscribe(t, qos=0)

    def on_message(_c: mqtt.Client, _ud: Any, msg: mqtt.MQTTMessage) -> None:
        try:
            payload = json.loads(msg.payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return
        if isinstance(payload, dict) and is_real_clap_payload(payload, min_sound_p2p=min_sound_p2p):
            clap_peak["val"] = int(payload["sound_level_raw"])
            ev.set()

    cli.on_connect = on_connect
    cli.on_message = on_message
    cli.connect(broker, port, keepalive=15)
    cli.loop_start()
    try:
        print(
            f"[CLAP] Listening on home/{location}/{sensor_id}/(event|telemetry) "
            f"for a clap (AO >= {min_sound_p2p}, timeout={timeout_s:.0f}s)...",
            flush=True,
        )
        ev.wait(timeout=timeout_s)
    finally:
        cli.loop_stop()
        cli.disconnect()
    return clap_peak["val"]


def detect_best_rotation(
    capture_url: str,
    *,
    model_path: pathlib.Path,
    device: str,
    detector: UltralyticsYoloDetector | None = None,
    matcher: OpenCvFaceIdentityMatcher | None = None,
) -> tuple[int | None, float]:
    """Fetch 1 snapshot in RAM and return (best_rotate_cw, best_score) across 0/90/180/270 deg."""
    print(f"[ROTATE-CHECK] Fetching 1 in-RAM snapshot from {capture_url}...", flush=True)
    raw_img, jpeg_bytes, cam_ms, sensor_hdr, http_ms = fetch_snapshot_in_memory(capture_url, rotate_cw=0)
    print(
        f"[ROTATE-CHECK] Captured {raw_img.size[0]}x{raw_img.size[1]} ({jpeg_bytes} B, "
        f"sensor={sensor_hdr}, cam={cam_ms}ms, fetch={http_ms:.0f}ms)",
        flush=True,
    )
    det = detector or UltralyticsYoloDetector(model_path=model_path, device=device)
    mat = matcher or OpenCvFaceIdentityMatcher(owner_profile=None, auto_download=True)

    best_rot: int | None = None
    best_score = 0.0
    try:
        for deg in (0, 90, 180, 270):
            img = apply_rotation(raw_img, deg) if deg != 0 else raw_img
            try:
                dets = det.detect(img, conf_threshold=0.25)
                persons = [d for d in dets if d.label == "person"]
                max_p_conf = max((p.conf for p in persons), default=0.0)
                face_hit = mat.detect_primary_face_and_embedding(img)
                face_score = face_hit[0] if face_hit else 0.0
                combined = max_p_conf + face_score * 1.5
                print(
                    f"  rotate={deg:>3} deg -> size={img.size[0]}x{img.size[1]} | "
                    f"persons={len(persons)} (max_conf={max_p_conf:.3f}) | "
                    f"face_score={face_score:.3f}",
                    flush=True,
                )
                if combined > best_score:
                    best_score = combined
                    best_rot = deg
            finally:
                if deg != 0:
                    img.close()
    finally:
        raw_img.close()
    return best_rot, best_score


def run_check_rotation(
    capture_url: str, *, model_path: pathlib.Path, device: str, speak: bool = False
) -> int:
    best_rot, best_score = detect_best_rotation(capture_url, model_path=model_path, device=device)
    if best_rot is None or best_score <= 0.0:
        speak_cue(
            "No person or face detected at any angle. Please stand closer in good light and try again.",
            enabled=speak,
        )
        return 1

    print(f"\n[ROTATE-CHECK] Recommended flag for your tripod mount: `--rotate {best_rot}`", flush=True)
    speak_cue(f"Best camera rotation is {best_rot} degrees.", enabled=speak)
    return 0


def run_enroll(
    capture_url: str,
    *,
    rotate_cw: int,
    samples: int,
    interval_s: float,
    output_path: pathlib.Path,
    cosine_threshold: float,
    min_face_score: float,
    append_existing: bool = False,
    speak: bool = False,
) -> int:
    matcher = OpenCvFaceIdentityMatcher(owner_profile=None, auto_download=True)
    embeddings: list[np.ndarray] = []
    max_attempts = max(samples * 3, samples + 6)
    pose_prompts = [
        "Look straight at the camera.",
        "Turn your head slightly left.",
        "Turn your head slightly right.",
        "Look straight again.",
        "Take a small step back and look straight.",
        "One final straight look.",
    ]

    print(
        f"[ENROLL] Collecting {samples} clean face embeddings for 'you' from {capture_url} "
        f"(rotate={rotate_cw} deg, zero raw photos saved)...",
        flush=True,
    )
    speak_cue("Starting enrollment. Look straight at the camera.", enabled=speak)

    for attempt in range(1, max_attempts + 1):
        if len(embeddings) >= samples:
            break
        try:
            img, _jb, _cm, _sh, http_ms = fetch_snapshot_in_memory(capture_url, rotate_cw=rotate_cw)
        except Exception as exc:
            print(f"  attempt {attempt}: capture error ({exc})", flush=True)
            time.sleep(interval_s)
            continue

        try:
            hit = matcher.detect_primary_face_and_embedding(img)
        finally:
            img.close()

        if hit is None:
            print(
                f"  attempt {attempt}: no face found (fetch={http_ms:.0f}ms) — look toward cam01 & check --rotate",
                flush=True,
            )
            if attempt % 2 == 0:
                speak_cue("No face seen yet. Please face the camera.", enabled=speak)
        else:
            score, (fx, fy, fw, fh), emb = hit
            if score < min_face_score:
                print(
                    f"  attempt {attempt}: face score too low ({score:.3f} < {min_face_score:.2f}, box={fw}x{fh}px) — move slightly closer",
                    flush=True,
                )
                speak_cue("Please step slightly closer to the camera.", enabled=speak)
            else:
                embeddings.append(emb)
                print(
                    f"  [OK {len(embeddings)}/{samples}] face_score={score:.3f} box={fw}x{fh}px "
                    f"(pixels discarded in RAM)",
                    flush=True,
                )
                if len(embeddings) < samples:
                    next_hint = pose_prompts[min(len(embeddings), len(pose_prompts) - 1)]
                    speak_cue(f"Got {len(embeddings)} of {samples}. {next_hint}", enabled=speak)

        if len(embeddings) < samples:
            time.sleep(interval_s)

    if len(embeddings) < max(2, samples // 2):
        print(
            f"[ENROLL] Only collected {len(embeddings)}/{samples} usable faces — aborting without overwriting profile.",
            flush=True,
        )
        speak_cue("Enrollment did not get enough clear faces. Please try again in good light.", enabled=speak)
        return 1

    combined_embeddings: list[np.ndarray] = []
    prior_count = 0
    if append_existing and output_path.exists():
        existing_profile = OwnerProfile.load(output_path)
        combined_embeddings.extend([np.asarray(e, dtype=np.float32) for e in existing_profile.embeddings])
        prior_count = len(combined_embeddings)
    combined_embeddings.extend(embeddings)

    # Self-consistency diagnostic across enrolled samples
    sims = [
        float(np.dot(combined_embeddings[i], combined_embeddings[j]))
        for i in range(len(combined_embeddings))
        for j in range(i + 1, len(combined_embeddings))
    ]
    min_self = min(sims) if sims else 1.0
    med_self = float(np.median(sims)) if sims else 1.0

    profile = OwnerProfile.from_embeddings(
        combined_embeddings,
        label="you",
        model="sface_2021dec",
        cosine_threshold=cosine_threshold,
    )
    saved = profile.save(output_path)
    mode_msg = f"appended {len(embeddings)} to {prior_count} prior -> " if prior_count > 0 else ""
    print(
        f"\n[ENROLL] Saved {mode_msg}{profile.sample_count} numeric 128-D embeddings -> {saved} (gitignored)\n"
        f"         Self-similarity across your samples: median={med_self:.3f}, min={min_self:.3f} "
        f"(owner threshold={cosine_threshold:.2f})",
        flush=True,
    )
    speak_cue(f"Enrollment complete! Saved {profile.sample_count} face vectors for you.", enabled=speak)
    return 0


def run_verify(
    capture_url: str,
    *,
    rotate_cw: int,
    profile_path: pathlib.Path,
    model_path: pathlib.Path,
    device: str,
    conf_threshold: float,
    owner_threshold: float | None,
    speak: bool = False,
) -> int:
    if not profile_path.exists():
        print(f"[VERIFY] Owner profile not found at {profile_path}. Run enroll_owner.py first.", flush=True)
        return 1

    profile = OwnerProfile.load(profile_path)
    detector = UltralyticsYoloDetector(model_path=model_path, device=device)
    matcher = OpenCvFaceIdentityMatcher(
        owner_profile=profile,
        owner_threshold=owner_threshold,
        auto_download=True,
    )

    img, jb, cam_ms, sensor_hdr, http_ms = fetch_snapshot_in_memory(capture_url, rotate_cw=rotate_cw)
    try:
        dets = detector.detect(img, conf_threshold=conf_threshold)
        persons = [d for d in dets if d.label == "person"]
        boxes = [(p.cx, p.cy, p.w, p.h) for p in persons]
        id_results = matcher.classify_person_boxes(img, boxes)
    finally:
        img.close()

    summary = summarize_identities(id_results, identity_enabled=True)
    print(
        f"[VERIFY] sensor={sensor_hdr} ({jb} B, cam={cam_ms}ms, fetch={http_ms:.0f}ms) | "
        f"persons={len(persons)} | identities={summary['person_identities']} | "
        f"owner={summary['owner_detected']} guests={summary['guest_count']} "
        f"unverified={summary['unverified_person_count']} min_guests_implied={summary['min_guests_implied']}",
        flush=True,
    )
    for i, (p, res) in enumerate(zip(persons, id_results), start=1):
        print(
            f"  Person #{i}: identity={res.identity:<10} reason={res.identity_reason:<33} "
            f"yolo_conf={p.conf:.3f} face={res.face_detected} sim={res.owner_similarity}",
            flush=True,
        )
    if len(persons) == 0:
        speak_cue("Verification saw no people in frame.", enabled=speak)
    else:
        parts: list[str] = []
        if summary["owner_detected"]:
            parts.append("you")
        if summary["guest_count"] > 0:
            parts.append(f"{summary['guest_count']} guest" + ("s" if summary["guest_count"] > 1 else ""))
        if summary["unverified_person_count"] > 0:
            parts.append(f"{summary['unverified_person_count']} unverified")
        speak_cue(f"Verification detected {len(persons)} people: {', '.join(parts)}.", enabled=speak)
    return 0


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="TillYes Home Guardian — Local Privacy-First Owner ('you') Enrollment CLI"
    )
    parser.add_argument("--broker", default="192.168.0.24", help="Local Mosquitto broker IP")
    parser.add_argument("--port", type=int, default=1883, help="Local Mosquitto port")
    parser.add_argument("--location", default="livingroom", help="Camera room/location")
    parser.add_argument("--cam-id", default="cam01", help="Camera device_id")
    parser.add_argument(
        "--capture-url",
        default=None,
        help="Optional LAN capture URL override (otherwise auto-discovered from Mosquitto retained /status)",
    )
    parser.add_argument(
        "--rotate",
        type=int,
        choices=(0, 90, 180, 270),
        default=270,
        help="Clockwise rotation in degrees (default: 270 for vertical Freenove tripod mount)",
    )
    parser.add_argument("--samples", type=int, default=6, help="Number of face samples to enroll (default: 6)")
    parser.add_argument("--interval", type=float, default=1.5, help="Seconds between enrollment captures")
    parser.add_argument(
        "--output",
        type=pathlib.Path,
        default=DEFAULT_OWNER_PROFILE_PATH,
        help="Output gitignored numeric profile JSON (default: vision/models/owner_profile.json)",
    )
    parser.add_argument(
        "--threshold",
        type=float,
        default=DEFAULT_OWNER_COSINE_THRESHOLD,
        help=f"SFace cosine similarity threshold for 'you' (default: {DEFAULT_OWNER_COSINE_THRESHOLD})",
    )
    parser.add_argument("--min-face-score", type=float, default=0.65, help="Minimum YuNet face confidence for enrollment")
    parser.add_argument("--model", type=pathlib.Path, default=DEFAULT_MODEL_PATH, help="Local YOLO model path")
    parser.add_argument("--device", default="auto", help="YOLO torch device (auto/mps/cpu)")
    parser.add_argument("--conf", type=float, default=0.35, help="YOLO person confidence threshold")
    parser.add_argument("--check-rotation", action="store_true", help="Test 0/90/180/270 deg on 1 frame and exit")
    parser.add_argument("--auto-rotate", action="store_true", help="Auto-detect best rotation on frame 1 before enrolling")
    parser.add_argument("--verify", action="store_true", help="Verify live multi-person 'you' vs 'guest' on 1 frame")
    parser.add_argument(
        "--verify-after",
        action="store_true",
        help="Run a live verification snapshot immediately after enrollment finishes",
    )
    parser.add_argument(
        "--wait-clap",
        action="store_true",
        help="Wait hands-free for a real clap (AO >= 80) on sensor01 over MQTT before starting capture",
    )
    parser.add_argument("--sensor-id", default="sensor01", help="Multisensor device_id for --wait-clap (default: sensor01)")
    parser.add_argument("--clap-threshold", type=int, default=80, help="Minimum sound_level_raw for --wait-clap (default: 80)")
    parser.add_argument("--clap-timeout", type=float, default=90.0, help="Seconds to wait for clap (default: 90)")
    parser.add_argument(
        "--append",
        action="store_true",
        help="Append new multi-day/lighting embeddings to existing owner_profile.json instead of overwriting",
    )
    parser.add_argument("--delay", type=float, default=0.0, help="Optional countdown seconds before capture")
    parser.add_argument("--speak", action="store_true", help="Speak hands-free prompts aloud using macOS 'say'")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    capture_url = args.capture_url
    if not capture_url:
        capture_url = discover_camera_url(
            broker=args.broker,
            port=args.port,
            location=args.location,
            cam_id=args.cam_id,
        )
    if not capture_url:
        msg = (
            f"Could not discover online LAN URL for {args.location}/{args.cam_id} via {args.broker}:{args.port}. "
            "Ensure cam01 is powered on and connected to Mosquitto, or pass --capture-url."
        )
        print(f"[ERROR] {msg}", flush=True)
        speak_cue("Camera zero one is not online yet. Please plug in the camera first.", enabled=args.speak)
        return 1
    if not is_local_lan_url(capture_url):
        print(f"[ERROR] Refusing non-LAN camera URL: {capture_url}", flush=True)
        return 1

    if args.wait_clap:
        speak_cue(
            "Stand in front of camera zero one in good light, then clap loudly once when you are ready.",
            enabled=args.speak,
        )
        peak = wait_for_clap(
            broker=args.broker,
            port=args.port,
            location=args.location,
            sensor_id=args.sensor_id,
            min_sound_p2p=args.clap_threshold,
            timeout_s=args.clap_timeout,
        )
        if peak is None:
            print("[CLAP] Timed out waiting for clap.", flush=True)
            speak_cue("Timed out waiting for a clap.", enabled=args.speak)
            return 1
        print(f"[CLAP] Detected clap (AO={peak})! Starting capture...", flush=True)
        speak_cue("Clap heard! Hold still.", enabled=args.speak)
        time.sleep(0.6)
    elif args.delay > 0:
        # Pre-cache OpenCV ONNX weights BEFORE starting the countdown so capture begins instantly at 0
        ensure_opencv_face_models()
        total_delay = max(1, int(round(args.delay)))
        speak_cue(f"Starting in {total_delay} seconds. Please step in front of camera zero one.", enabled=args.speak)
        if total_delay > 4:
            time.sleep(total_delay - 4)
            speak_cue("3, 2, 1, hold still.", enabled=args.speak)
            time.sleep(1.0)
        else:
            time.sleep(total_delay)

    if args.check_rotation:
        return run_check_rotation(capture_url, model_path=args.model, device=args.device, speak=args.speak)
    if args.verify:
        return run_verify(
            capture_url,
            rotate_cw=args.rotate,
            profile_path=args.output,
            model_path=args.model,
            device=args.device,
            conf_threshold=args.conf,
            owner_threshold=args.threshold,
            speak=args.speak,
        )

    rotate_cw = args.rotate
    if args.auto_rotate:
        best_rot, best_score = detect_best_rotation(capture_url, model_path=args.model, device=args.device)
        if best_rot is not None and best_score > 0.0:
            rotate_cw = best_rot
            print(f"[AUTO-ROTATE] Selected upright rotation: {rotate_cw} deg", flush=True)
            speak_cue(f"Detected camera angle {rotate_cw} degrees.", enabled=args.speak)
        else:
            print(f"[AUTO-ROTATE] No clear hit on frame 1; keeping --rotate {rotate_cw}", flush=True)

    rc = run_enroll(
        capture_url,
        rotate_cw=rotate_cw,
        samples=args.samples,
        interval_s=args.interval,
        output_path=args.output,
        cosine_threshold=args.threshold,
        min_face_score=args.min_face_score,
        append_existing=args.append,
        speak=args.speak,
    )
    if rc == 0 and args.verify_after:
        time.sleep(1.0)
        return run_verify(
            capture_url,
            rotate_cw=rotate_cw,
            profile_path=args.output,
            model_path=args.model,
            device=args.device,
            conf_threshold=args.conf,
            owner_threshold=args.threshold,
            speak=args.speak,
        )
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
