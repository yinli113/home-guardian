#!/usr/bin/env python3
"""TillYes Home Guardian — Phase 4 Event-Triggered Local YOLO Vision Worker.

100% local-first & privacy-preserving:
  - Zero continuous 24/7 video recording or polling.
  - Subscribes to local Mosquitto triggers (PIR, sound, light, ultrasonic steps,
    or explicit manual triggers) with a per-location cooldown.
  - Fetches ONE single-frame JPEG on demand from cam01 over the local LAN into RAM,
    runs local YOLO object/person detection on Apple Silicon (MPS) or CPU, discards
    the image bytes immediately, and publishes lightweight structured JSON to:
        home/<location>/<cam_device_id>/vision

Usage:
  # Run live event-triggered worker (auto-discovers cam01 IP via retained MQTT status):
  .venv/bin/python vision/yolo_worker.py --broker 192.168.0.24 --location livingroom

  # Trigger one immediate hardware smoke test against cam01 and publish to MQTT:
  .venv/bin/python vision/yolo_worker.py --broker 192.168.0.24 --capture-url http://192.168.0.179/capture --once
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime
import io
import ipaddress
import json
import pathlib
import queue
import signal
import sys
import threading
import time
import urllib.parse
from typing import Any, Protocol

import paho.mqtt.client as mqtt
import requests
from PIL import Image

REPO_ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from vision.face_identity import (  # noqa: E402
    DEFAULT_OWNER_PROFILE_PATH,
    OpenCvFaceIdentityMatcher,
    OwnerProfile,
    PersonIdentityResult,
    summarize_identities,
)

DEFAULT_MODEL_PATH = REPO_ROOT / "vision" / "models" / "yolo11n.pt"

DEFAULT_TRIGGER_EVENTS = frozenset({"PIR_MOTION_START", "SOUND_EVENT", "LIGHT_CHANGE"})
MIN_REAL_SOUND_P2P = 80
ULTRASONIC_STEP_CM = 35.0
ULTRASONIC_NEAR_CM = 120.0


@dataclasses.dataclass(frozen=True)
class TriggerRequest:
    location: str
    source_device: str
    event: str
    trigger_ts: str
    force: bool = False


@dataclasses.dataclass(frozen=True)
class CameraEndpoint:
    device_id: str
    location: str
    capture_url: str
    online: bool = True
    sensor: str = "UNKNOWN"
    pixel_mode: str = "UNKNOWN"


@dataclasses.dataclass(frozen=True)
class DetectionItem:
    label: str
    class_id: int
    conf: float
    cx: float
    cy: float
    w: float
    h: float
    identity: str | None = None
    identity_reason: str | None = None
    face_detected: bool | None = None
    owner_similarity: float | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "class": self.label,
            "class_id": self.class_id,
            "conf": round(self.conf, 4),
            "cx": round(self.cx, 4),
            "cy": round(self.cy, 4),
            "w": round(self.w, 4),
            "h": round(self.h, 4),
        }
        if self.identity is not None:
            out["identity"] = self.identity
            out["identity_reason"] = self.identity_reason
            out["face_detected"] = bool(self.face_detected)
            out["owner_similarity"] = (
                round(float(self.owner_similarity), 4) if self.owner_similarity is not None else None
            )
        return out


class DetectorProtocol(Protocol):
    model_name: str
    device_backend: str

    def detect(self, image: Image.Image, conf_threshold: float) -> list[DetectionItem]:
        ...


def utc_now_iso() -> tuple[str, int]:
    now = datetime.datetime.now(datetime.timezone.utc)
    return now.strftime("%Y-%m-%dT%H:%M:%SZ"), int(now.timestamp())


def is_local_lan_url(url: str) -> bool:
    """Enforce AGENTS.md §5.3: only allow local LAN or loopback HTTP snapshot URLs."""
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme != "http" or not parsed.hostname:
        return False
    host = parsed.hostname.strip().lower()
    if host == "localhost" or host.endswith(".local"):
        return True
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        return False
    return ip.is_private or ip.is_loopback or ip.is_link_local


def parse_camera_status(topic: str, payload: dict[str, Any]) -> CameraEndpoint | None:
    """Extract camera LAN endpoint metadata from home/<loc>/<cam_id>/status."""
    parts = topic.split("/")
    location = str(payload.get("location") or (parts[1] if len(parts) >= 4 else "unknown"))
    device_id = str(payload.get("device_id") or (parts[2] if len(parts) >= 4 else "cam01"))
    status = str(payload.get("status", "")).lower()
    online = status == "online"

    capture_url = payload.get("capture_url")
    if not capture_url and payload.get("ip"):
        capture_url = f"http://{payload['ip']}/capture"

    if not capture_url:
        if not online:
            return CameraEndpoint(
                device_id=device_id,
                location=location,
                capture_url="",
                online=False,
                sensor=str(payload.get("sensor", "UNKNOWN")),
                pixel_mode=str(payload.get("pixel_mode", "UNKNOWN")),
            )
        return None

    capture_url = str(capture_url)
    if not is_local_lan_url(capture_url):
        raise ValueError(f"Refusing non-LAN camera capture URL: {capture_url}")

    return CameraEndpoint(
        device_id=device_id,
        location=location,
        capture_url=capture_url,
        online=online,
        sensor=str(payload.get("sensor", "UNKNOWN")),
        pixel_mode=str(payload.get("pixel_mode", "UNKNOWN")),
    )


class TriggerGate:
    """Evaluates MQTT sensor events/telemetry and applies per-location cooldown."""

    def __init__(
        self,
        *,
        location: str,
        cam_device_id: str,
        cooldown_s: float = 5.0,
        trigger_events: frozenset[str] = DEFAULT_TRIGGER_EVENTS,
        enable_ultrasonic_step: bool = True,
    ) -> None:
        self.location = location
        self.cam_device_id = cam_device_id
        self.cooldown_s = max(0.0, cooldown_s)
        self.trigger_events = trigger_events
        self.enable_ultrasonic_step = enable_ultrasonic_step
        self._last_trigger_mono: dict[str, float] = {}
        self._last_valid_dist_cm: dict[str, float] = {}

    def _within_cooldown(self, location: str, now_mono: float) -> bool:
        prev = self._last_trigger_mono.get(location)
        if prev is None:
            return False
        return (now_mono - prev) < self.cooldown_s

    def record_fired(self, location: str, now_mono: float | None = None) -> None:
        self._last_trigger_mono[location] = time.monotonic() if now_mono is None else now_mono

    def evaluate(
        self, topic: str, payload: dict[str, Any], *, now_mono: float | None = None
    ) -> TriggerRequest | None:
        """Return a TriggerRequest if this MQTT message should trigger a snapshot."""
        now = time.monotonic() if now_mono is None else now_mono
        parts = topic.split("/")
        if len(parts) < 4 or parts[0] != "home":
            return None

        msg_location = str(payload.get("location") or parts[1])
        if self.location != "+" and msg_location != self.location:
            return None

        source_device = str(payload.get("device_id") or payload.get("source_device") or parts[2])
        channel = parts[3]

        # Explicit test / manual trigger on home/<loc>/<cam_id>/trigger
        if channel == "trigger" and parts[2] == self.cam_device_id:
            event_name = str(payload.get("event") or "MANUAL_TEST")
            force = bool(payload.get("force", True))
            if not force and self._within_cooldown(msg_location, now):
                return None
            trigger_ts = str(payload.get("utc_iso8601") or utc_now_iso()[0])
            return TriggerRequest(
                location=msg_location,
                source_device=source_device,
                event=event_name,
                trigger_ts=trigger_ts,
                force=force,
            )

        # Ignore camera's own non-trigger topics
        if source_device == self.cam_device_id:
            return None

        state = str(payload.get("state") or "MONITORING").upper()
        if state == "WARMUP":
            return None

        trigger_ts = str(payload.get("utc_iso8601") or utc_now_iso()[0])

        # 1. Event channel triggers (PIR_MOTION_START, verified SOUND_EVENT, LIGHT_CHANGE)
        if channel == "event":
            event_name = str(payload.get("event") or "")
            if event_name not in self.trigger_events:
                return None
            # Guard against legacy v0.1.0 stuck-sound_do false alarms
            if event_name == "SOUND_EVENT":
                sound_raw = payload.get("sound_level_raw")
                if sound_raw is not None and int(sound_raw) < MIN_REAL_SOUND_P2P:
                    return None
            if self._within_cooldown(msg_location, now):
                return None
            return TriggerRequest(
                location=msg_location,
                source_device=source_device,
                event=event_name,
                trigger_ts=trigger_ts,
            )

        # 2. Optional ultrasonic step-change trigger on telemetry
        if channel == "telemetry" and self.enable_ultrasonic_step:
            dist = payload.get("distance_cm")
            if dist is None:
                return None
            try:
                dist_cm = float(dist)
            except (TypeError, ValueError):
                return None
            if dist_cm < 2.0 or dist_cm > 400.0:
                return None

            prev_dist = self._last_valid_dist_cm.get(source_device)
            self._last_valid_dist_cm[source_device] = dist_cm
            if prev_dist is None:
                return None

            delta = abs(dist_cm - prev_dist)
            pir_active = bool(payload.get("pir", False))
            entered_near = dist_cm < ULTRASONIC_NEAR_CM <= prev_dist
            if delta >= ULTRASONIC_STEP_CM and (pir_active or entered_near):
                if self._within_cooldown(msg_location, now):
                    return None
                return TriggerRequest(
                    location=msg_location,
                    source_device=source_device,
                    event="ULTRASONIC_STEP",
                    trigger_ts=trigger_ts,
                )

        return None


def resolve_device_backend(preferred: str) -> str:
    """Pick Apple Silicon MPS automatically when available, falling back to CPU."""
    import torch

    pref = preferred.strip().lower()
    if pref != "auto":
        return pref
    if hasattr(torch.backends, "mps") and torch.backends.mps.is_available():
        return "mps"
    return "cpu"


class UltralyticsYoloDetector:
    """Thin local Ultralytics YOLO wrapper running in-memory on PIL images."""

    def __init__(self, model_path: pathlib.Path = DEFAULT_MODEL_PATH, device: str = "auto") -> None:
        from ultralytics import YOLO

        model_path.parent.mkdir(parents=True, exist_ok=True)
        self.model_path = model_path
        self.model_name = model_path.name
        self.device_backend = resolve_device_backend(device)
        # Ultralytics downloads yolo11n.pt once into model_path if not already cached locally
        self._model = YOLO(str(model_path))
        # Warm up Apple Silicon MPS / CPU graph once at startup so live triggers don't pay JIT latency
        t_warm = time.perf_counter()
        dummy = Image.new("RGB", (640, 480))
        try:
            self._model.predict(source=dummy, conf=0.5, device=self.device_backend, verbose=False)
        finally:
            dummy.close()
        warm_ms = (time.perf_counter() - t_warm) * 1000.0
        print(
            f"[YOLO] Loaded {self.model_name} on {self.device_backend} (warmup={warm_ms:.1f}ms)",
            flush=True,
        )

    def detect(self, image: Image.Image, conf_threshold: float) -> list[DetectionItem]:
        results = self._model.predict(
            source=image,
            conf=conf_threshold,
            iou=0.7,
            max_det=50,
            device=self.device_backend,
            verbose=False,
        )
        if not results:
            return []

        result = results[0]
        names = result.names or {}
        width, height = image.size
        width = max(1, width)
        height = max(1, height)

        items: list[DetectionItem] = []
        boxes = result.boxes
        if boxes is None or len(boxes) == 0:
            return items

        for box in boxes:
            cls_id = int(box.cls.item())
            conf = float(box.conf.item())
            x1, y1, x2, y2 = [float(v) for v in box.xyxy[0].tolist()]
            cx = ((x1 + x2) / 2.0) / width
            cy = ((y1 + y2) / 2.0) / height
            bw = max(0.0, x2 - x1) / width
            bh = max(0.0, y2 - y1) / height
            label = str(names.get(cls_id, f"class_{cls_id}"))
            items.append(
                DetectionItem(
                    label=label,
                    class_id=cls_id,
                    conf=conf,
                    cx=min(1.0, max(0.0, cx)),
                    cy=min(1.0, max(0.0, cy)),
                    w=min(1.0, max(0.0, bw)),
                    h=min(1.0, max(0.0, bh)),
                )
            )

        items.sort(key=lambda d: d.conf, reverse=True)
        return items


def build_vision_payload(
    *,
    device_id: str,
    location: str,
    sequence_id: int,
    trigger: TriggerRequest,
    camera_sensor: str,
    image_size: tuple[int, int],
    jpeg_bytes: int,
    camera_capture_ms: int | None,
    http_fetch_ms: float,
    inference_ms: float,
    total_latency_ms: float,
    model_name: str,
    device_backend: str,
    conf_threshold: float,
    detections: list[DetectionItem],
    identity_enabled: bool = False,
) -> dict[str, Any]:
    """Assemble schema-versioned structured vision JSON (zero raw image pixels)."""
    utc_iso, epoch_s = utc_now_iso()
    persons = [d for d in detections if d.label == "person"]
    detected_classes = sorted({d.label for d in detections})

    id_results = [
        PersonIdentityResult(
            identity=p.identity or "unverified",
            identity_reason=p.identity_reason or ("no_owner_profile" if not identity_enabled else "no_visible_face"),
            face_detected=bool(p.face_detected),
            owner_similarity=p.owner_similarity,
        )
        for p in persons
    ]
    id_summary = summarize_identities(id_results, identity_enabled=identity_enabled)

    return {
        "schema_version": "1.1",
        "msg_type": "vision_detection",
        "device_id": device_id,
        "location": location,
        "utc_iso8601": utc_iso,
        "epoch_s": epoch_s,
        "sequence_id": sequence_id,
        "trigger_source_device": trigger.source_device,
        "trigger_event": trigger.event,
        "trigger_ts": trigger.trigger_ts,
        "camera_sensor": camera_sensor,
        "image_width": image_size[0],
        "image_height": image_size[1],
        "jpeg_bytes": jpeg_bytes,
        "camera_capture_ms": camera_capture_ms,
        "http_fetch_ms": round(http_fetch_ms, 1),
        "inference_ms": round(inference_ms, 1),
        "total_latency_ms": round(total_latency_ms, 1),
        "model": model_name,
        "device_backend": device_backend,
        "conf_threshold": conf_threshold,
        "person_detected": len(persons) > 0,
        "person_count": len(persons),
        "object_count": len(detections),
        "max_person_conf": round(max((p.conf for p in persons), default=0.0), 4) if persons else None,
        "detected_classes": detected_classes,
        **id_summary,
        "detections": [d.to_dict() for d in detections],
    }


def apply_rotation(image: Image.Image, rotate_cw: int) -> Image.Image:
    """Rotate image clockwise by 0, 90, 180, or 270 degrees (for vertical PCB mounting)."""
    deg = rotate_cw % 360
    if deg == 0:
        return image
    if deg == 90:
        return image.transpose(Image.Transpose.ROTATE_270)
    if deg == 180:
        return image.transpose(Image.Transpose.ROTATE_180)
    if deg == 270:
        return image.transpose(Image.Transpose.ROTATE_90)
    raise ValueError(f"Unsupported rotation angle {rotate_cw}; expected 0, 90, 180, or 270")


def fetch_snapshot_in_memory(
    capture_url: str, *, timeout_s: float = 5.0, rotate_cw: int = 0
) -> tuple[Image.Image, int, int | None, str, float]:
    """Fetch a single JPEG over the local LAN directly into RAM (no disk writes)."""
    if not is_local_lan_url(capture_url):
        raise ValueError(f"Refusing non-LAN camera capture URL: {capture_url}")

    t0 = time.perf_counter()
    resp = requests.get(capture_url, timeout=timeout_s)
    resp.raise_for_status()
    http_fetch_ms = (time.perf_counter() - t0) * 1000.0

    raw_bytes = resp.content
    if not raw_bytes:
        raise RuntimeError("Camera returned empty response body")

    cam_ms_hdr = resp.headers.get("X-Capture-Ms")
    camera_capture_ms = int(cam_ms_hdr) if cam_ms_hdr and cam_ms_hdr.isdigit() else None
    sensor_hdr = resp.headers.get("X-Home-Guardian-Sensor", "UNKNOWN")

    with Image.open(io.BytesIO(raw_bytes)) as img:
        rgb_image = img.convert("RGB")
        rgb_image.load()
        if rotate_cw % 360 != 0:
            rotated = apply_rotation(rgb_image, rotate_cw)
            rgb_image.close()
            rgb_image = rotated

    return rgb_image, len(raw_bytes), camera_capture_ms, sensor_hdr, http_fetch_ms


class EventTriggeredVisionWorker:
    """Connects local Mosquitto sensor triggers to on-demand cam01 snapshots + local YOLO."""

    def __init__(
        self,
        *,
        broker: str,
        port: int,
        location: str,
        cam_device_id: str,
        detector: DetectorProtocol,
        conf_threshold: float = 0.35,
        cooldown_s: float = 5.0,
        capture_url: str | None = None,
        http_timeout_s: float = 5.0,
        enable_ultrasonic_step: bool = True,
        rotate_cw: int = 0,
        identity_matcher: OpenCvFaceIdentityMatcher | None = None,
    ) -> None:
        if rotate_cw % 360 not in (0, 90, 180, 270):
            raise ValueError(f"rotate_cw must be 0, 90, 180, or 270 (got {rotate_cw})")
        self.broker = broker
        self.port = port
        self.location = location
        self.cam_device_id = cam_device_id
        self.detector = detector
        self.conf_threshold = conf_threshold
        self.http_timeout_s = http_timeout_s
        self.rotate_cw = rotate_cw % 360
        self.identity_matcher = identity_matcher

        self._gate = TriggerGate(
            location=location,
            cam_device_id=cam_device_id,
            cooldown_s=cooldown_s,
            enable_ultrasonic_step=enable_ultrasonic_step,
        )
        self._endpoint_lock = threading.Lock()
        self._endpoint: CameraEndpoint | None = None
        if capture_url:
            if not is_local_lan_url(capture_url):
                raise ValueError(f"Refusing non-LAN camera capture URL: {capture_url}")
            self._endpoint = CameraEndpoint(
                device_id=cam_device_id,
                location=location,
                capture_url=capture_url,
                online=True,
            )

        self._queue: queue.Queue[TriggerRequest] = queue.Queue(maxsize=2)
        self._stop_event = threading.Event()
        self._sequence_id = 0
        self._vision_topic = f"home/{location}/{cam_device_id}/vision"

        self._client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=f"tillyes-vision-worker-{location}-{cam_device_id}",
        )
        self._client.on_connect = self._on_connect
        self._client.on_message = self._on_message

    def _get_endpoint(self) -> CameraEndpoint | None:
        with self._endpoint_lock:
            return self._endpoint

    def _set_endpoint(self, ep: CameraEndpoint) -> None:
        with self._endpoint_lock:
            # Preserve previously known capture_url if an LWT offline payload lacks IP
            if not ep.capture_url and self._endpoint is not None:
                ep = dataclasses.replace(ep, capture_url=self._endpoint.capture_url)
            self._endpoint = ep

    def _on_connect(
        self,
        client: mqtt.Client,
        userdata: Any,
        flags: Any,
        reason_code: Any,
        properties: Any,
    ) -> None:
        print(
            f"[MQTT] Connected to {self.broker}:{self.port} (rc={reason_code})",
            flush=True,
        )
        topics = [
            (f"home/{self.location}/{self.cam_device_id}/status", 0),
            (f"home/{self.location}/{self.cam_device_id}/trigger", 0),
            (f"home/{self.location}/+/event", 0),
            (f"home/{self.location}/+/telemetry", 0),
        ]
        for topic, qos in topics:
            client.subscribe(topic, qos=qos)
            print(f"[MQTT] Subscribed -> {topic}", flush=True)

    def _on_message(self, client: mqtt.Client, userdata: Any, msg: mqtt.MQTTMessage) -> None:
        try:
            payload = json.loads(msg.payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return
        if not isinstance(payload, dict):
            return

        status_topic = f"home/{self.location}/{self.cam_device_id}/status"
        if msg.topic == status_topic:
            try:
                ep = parse_camera_status(msg.topic, payload)
            except ValueError as exc:
                print(f"[CAM] Ignored unsafe status payload: {exc}", flush=True)
                return
            if ep is not None:
                self._set_endpoint(ep)
                print(
                    f"[CAM] Status update: device={ep.device_id} online={ep.online} "
                    f"sensor={ep.sensor} url={ep.capture_url or '<unknown>'}",
                    flush=True,
                )
            return

        trigger = self._gate.evaluate(msg.topic, payload)
        if trigger is None:
            return

        try:
            self._queue.put_nowait(trigger)
            self._gate.record_fired(trigger.location)
            print(
                f"[TRIGGER] Queued {trigger.event} from {trigger.source_device} "
                f"(location={trigger.location})",
                flush=True,
            )
        except queue.Full:
            print(
                f"[TRIGGER] Worker busy; coalesced {trigger.event} from {trigger.source_device}",
                flush=True,
            )

    def process_trigger(self, trigger: TriggerRequest, *, publish: bool = True) -> dict[str, Any] | None:
        ep = self._get_endpoint()
        if ep is None or not ep.capture_url:
            print(
                f"[VISION] Skipping {trigger.event}: camera {self.cam_device_id} URL unknown "
                "(waiting for retained /status or --capture-url)",
                flush=True,
            )
            return None
        if not ep.online:
            print(
                f"[VISION] Skipping {trigger.event}: camera {self.cam_device_id} is offline",
                flush=True,
            )
            return None

        t_total = time.perf_counter()
        try:
            image, jpeg_bytes, cam_ms, sensor_hdr, http_ms = fetch_snapshot_in_memory(
                ep.capture_url, timeout_s=self.http_timeout_s, rotate_cw=self.rotate_cw
            )
        except Exception as exc:
            print(f"[VISION] Capture failed from {ep.capture_url}: {exc}", flush=True)
            return None

        img_size = image.size
        t_inf = time.perf_counter()
        identity_enabled = bool(
            self.identity_matcher is not None and self.identity_matcher.owner_profile is not None
        )
        try:
            detections = self.detector.detect(image, self.conf_threshold)
            if self.identity_matcher is not None:
                person_indices = [i for i, d in enumerate(detections) if d.label == "person"]
                if person_indices:
                    boxes = [(detections[i].cx, detections[i].cy, detections[i].w, detections[i].h) for i in person_indices]
                    id_results = self.identity_matcher.classify_person_boxes(image, boxes)
                    updated = list(detections)
                    for det_idx, id_res in zip(person_indices, id_results):
                        updated[det_idx] = dataclasses.replace(
                            updated[det_idx],
                            identity=id_res.identity,
                            identity_reason=id_res.identity_reason,
                            face_detected=id_res.face_detected,
                            owner_similarity=id_res.owner_similarity,
                        )
                    detections = updated
        finally:
            image.close()
        inference_ms = (time.perf_counter() - t_inf) * 1000.0
        total_ms = (time.perf_counter() - t_total) * 1000.0

        self._sequence_id += 1
        sensor_name = sensor_hdr if sensor_hdr != "UNKNOWN" else ep.sensor
        payload = build_vision_payload(
            device_id=self.cam_device_id,
            location=trigger.location,
            sequence_id=self._sequence_id,
            trigger=trigger,
            camera_sensor=sensor_name,
            image_size=img_size,
            jpeg_bytes=jpeg_bytes,
            camera_capture_ms=cam_ms,
            http_fetch_ms=http_ms,
            inference_ms=inference_ms,
            total_latency_ms=total_ms,
            model_name=self.detector.model_name,
            device_backend=self.detector.device_backend,
            conf_threshold=self.conf_threshold,
            detections=detections,
            identity_enabled=identity_enabled,
        )

        if publish:
            wire = json.dumps(payload, separators=(",", ":"))
            info = self._client.publish(self._vision_topic, wire, qos=0, retain=False)
            if info.rc != mqtt.MQTT_ERR_SUCCESS:
                print(f"[MQTT] Publish failed rc={info.rc}", flush=True)

        print(
            f"[VISION] #{payload['sequence_id']} trigger={trigger.event}({trigger.source_device}) "
            f"person={payload['person_detected']} count={payload['person_count']} "
            f"identities={payload['person_identities']} owner={payload['owner_detected']} "
            f"guests={payload['guest_count']} classes={payload['detected_classes']} "
            f"max_person_conf={payload['max_person_conf']} "
            f"fetch={payload['http_fetch_ms']}ms inf={payload['inference_ms']}ms "
            f"total={payload['total_latency_ms']}ms backend={payload['device_backend']}",
            flush=True,
        )
        return payload

    def run_once(self, trigger_event: str = "MANUAL_TEST") -> dict[str, Any] | None:
        self._client.connect(self.broker, self.port, keepalive=30)
        self._client.loop_start()
        try:
            # Wait briefly for retained camera status if no explicit --capture-url was given
            deadline = time.monotonic() + 3.0
            while self._get_endpoint() is None and time.monotonic() < deadline:
                time.sleep(0.1)
            trigger = TriggerRequest(
                location=self.location,
                source_device="cli_once",
                event=trigger_event,
                trigger_ts=utc_now_iso()[0],
                force=True,
            )
            payload = self.process_trigger(trigger, publish=True)
            time.sleep(0.25)  # Allow paho network thread to flush MQTT publish
            return payload
        finally:
            self._client.loop_stop()
            self._client.disconnect()

    def run_forever(self) -> None:
        def _handle_signal(signum: int, _frame: Any) -> None:
            print(f"\n[VISION] Caught signal {signum}; shutting down cleanly...", flush=True)
            self._stop_event.set()

        signal.signal(signal.SIGINT, _handle_signal)
        signal.signal(signal.SIGTERM, _handle_signal)

        print(
            f"[VISION] Starting event-triggered YOLO worker | broker={self.broker}:{self.port} | "
            f"location={self.location} | cam={self.cam_device_id} | model={self.detector.model_name} | "
            f"backend={self.detector.device_backend} | conf>={self.conf_threshold} | "
            f"cooldown={self._gate.cooldown_s}s | rotate={self.rotate_cw}deg",
            flush=True,
        )
        self._client.connect(self.broker, self.port, keepalive=30)
        self._client.loop_start()
        try:
            while not self._stop_event.is_set():
                try:
                    trigger = self._queue.get(timeout=0.5)
                except queue.Empty:
                    continue
                self.process_trigger(trigger, publish=True)
        finally:
            self._client.loop_stop()
            self._client.disconnect()
            print("[VISION] Stopped cleanly.", flush=True)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="TillYes Home Guardian — Event-Triggered Local YOLO Vision Worker"
    )
    parser.add_argument("--broker", default="192.168.0.24", help="Local Mosquitto broker IP")
    parser.add_argument("--port", type=int, default=1883, help="Local Mosquitto port")
    parser.add_argument("--location", default="livingroom", help="Room/location topic segment")
    parser.add_argument("--cam-id", default="cam01", help="Camera device_id")
    parser.add_argument(
        "--capture-url",
        default=None,
        help="Optional LAN capture URL override (otherwise auto-discovered from cam01/status)",
    )
    parser.add_argument(
        "--model",
        type=pathlib.Path,
        default=DEFAULT_MODEL_PATH,
        help="Local YOLO weights path (default: vision/models/yolo11n.pt)",
    )
    parser.add_argument(
        "--device",
        default="auto",
        help="Torch device: auto (prefers Apple Silicon mps), mps, or cpu",
    )
    parser.add_argument("--conf", type=float, default=0.35, help="Detection confidence threshold")
    parser.add_argument(
        "--cooldown", type=float, default=5.0, help="Minimum seconds between sensor-triggered captures"
    )
    parser.add_argument(
        "--rotate",
        type=int,
        choices=(0, 90, 180, 270),
        default=0,
        help="Clockwise rotation in degrees applied in RAM before YOLO (use 270 when Freenove PCB stands vertically)",
    )
    parser.add_argument(
        "--no-ultrasonic-step",
        action="store_true",
        help="Disable ultrasonic step-change telemetry triggers (listen to /event and /trigger only)",
    )
    parser.add_argument(
        "--owner-profile",
        type=pathlib.Path,
        default=DEFAULT_OWNER_PROFILE_PATH,
        help="Gitignored numeric owner embedding JSON for 'you' vs 'guest' matching (auto-loaded if present)",
    )
    parser.add_argument(
        "--owner-threshold",
        type=float,
        default=None,
        help="Override SFace cosine similarity threshold for labeling 'you' (default: profile value / 0.38)",
    )
    parser.add_argument(
        "--disable-identity",
        action="store_true",
        help="Disable local 'you' vs 'guest' face identity matching even if owner_profile.json exists",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run one immediate snapshot + YOLO inference + MQTT publish and exit",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    detector = UltralyticsYoloDetector(model_path=args.model, device=args.device)

    identity_matcher: OpenCvFaceIdentityMatcher | None = None
    if not args.disable_identity and args.owner_profile.exists():
        profile = OwnerProfile.load(args.owner_profile)
        identity_matcher = OpenCvFaceIdentityMatcher(
            owner_profile=profile,
            owner_threshold=args.owner_threshold,
            auto_download=True,
        )
        print(
            f"[IDENTITY] Loaded local owner profile '{profile.label}' "
            f"({profile.sample_count} embeddings, threshold>={identity_matcher.owner_threshold:.2f}) "
            f"from {args.owner_profile}",
            flush=True,
        )
    elif not args.disable_identity:
        print(
            f"[IDENTITY] No owner profile found at {args.owner_profile} — people will be labeled 'unverified'. "
            "Run `.venv/bin/python vision/enroll_owner.py` to enroll 'you' locally.",
            flush=True,
        )

    worker = EventTriggeredVisionWorker(
        broker=args.broker,
        port=args.port,
        location=args.location,
        cam_device_id=args.cam_id,
        detector=detector,
        conf_threshold=args.conf,
        cooldown_s=args.cooldown,
        capture_url=args.capture_url,
        enable_ultrasonic_step=not args.no_ultrasonic_step,
        rotate_cw=args.rotate,
        identity_matcher=identity_matcher,
    )
    if args.once:
        result = worker.run_once()
        if result is None:
            return 1
        print(json.dumps(result, indent=2), flush=True)
        return 0
    worker.run_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
