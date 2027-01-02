#!/usr/bin/env python3
"""TillYes Home Guardian — 100% Local Privacy-First Owner ("you") vs. Guest Identity Matcher.

Uses OpenCV's built-in YuNet face detector (`cv2.FaceDetectorYN`) and SFace
128-D face recognizer (`cv2.FaceRecognizerSF`) — zero cloud APIs, zero extra
Python dependencies beyond the existing `opencv-python` in `.venv`, and zero
raw photos saved to disk.

Only numeric 128-D unit-normalized embeddings for the owner ("you") are stored
in gitignored `vision/models/owner_profile.json`. Guests never need enrollment:
  - At most ONE person per frame (highest cosine similarity >= threshold) is
    labeled `"you"`.
  - Other detected people with visible faces are labeled `"guest"`.
  - People whose face is not visible (back turned, far away, dark/dim) are
    labeled:
      * `"guest"` (`other_person_while_owner_present`) if `"you"` is ALREADY
        matched to a different person in the same frame; or
      * `"unverified"` (`no_visible_face`) otherwise — never falsely calling
        the owner a guest when walking away from the camera.
"""

from __future__ import annotations

import dataclasses
import datetime
import json
import pathlib
from typing import Any, Sequence

import numpy as np
import requests
from PIL import Image

REPO_ROOT = pathlib.Path(__file__).resolve().parents[1]
DEFAULT_MODELS_DIR = REPO_ROOT / "vision" / "models"
DEFAULT_OWNER_PROFILE_PATH = DEFAULT_MODELS_DIR / "owner_profile.json"
DEFAULT_YUNET_PATH = DEFAULT_MODELS_DIR / "face_detection_yunet_2023mar.onnx"
DEFAULT_SFACE_PATH = DEFAULT_MODELS_DIR / "face_recognition_sface_2021dec.onnx"

# Official OpenCV Zoo ONNX model weights (cached locally in gitignored vision/models/)
YUNET_MODEL_URL = (
    "https://github.com/opencv/opencv_zoo/raw/main/models/"
    "face_detection_yunet/face_detection_yunet_2023mar.onnx"
)
SFACE_MODEL_URL = (
    "https://github.com/opencv/opencv_zoo/raw/main/models/"
    "face_recognition_sface/face_recognition_sface_2021dec.onnx"
)

# OpenCV SFace official cosine threshold is 0.363; 0.38 adds a small safety margin on VGA GC0308.
# Faces in [DEFAULT_GUEST_MAX_COSINE, owner_threshold) or with blurry/angled face_score < 0.75
# stay "unverified" (never falsely accusing the owner of being a guest when walking or turning).
DEFAULT_OWNER_COSINE_THRESHOLD = 0.38
DEFAULT_GUEST_MAX_COSINE = 0.18
DEFAULT_YUNET_SCORE_THRESHOLD = 0.60
DEFAULT_MIN_GUEST_FACE_SCORE = 0.75


@dataclasses.dataclass(frozen=True)
class FaceObservation:
    """Per-person face extraction & similarity observation (input to pure assignment)."""

    face_detected: bool
    owner_similarity: float | None = None
    face_score: float | None = None


@dataclasses.dataclass(frozen=True)
class PersonIdentityResult:
    """Auditable per-person identity assignment."""

    identity: str  # "you" | "guest" | "unverified"
    identity_reason: str
    face_detected: bool
    owner_similarity: float | None = None


@dataclasses.dataclass(frozen=True)
class OwnerProfile:
    """Gitignored numeric-only owner embedding bank (zero raw image bytes)."""

    label: str
    model: str
    cosine_threshold: float
    created_utc: str
    embeddings: tuple[tuple[float, ...], ...]

    @property
    def sample_count(self) -> int:
        return len(self.embeddings)

    def max_cosine_similarity(self, feature_vec: Sequence[float] | np.ndarray) -> float:
        """Compute maximum cosine similarity between a candidate 128-D vector and owner bank."""
        vec = np.asarray(feature_vec, dtype=np.float32).reshape(-1)
        norm = float(np.linalg.norm(vec))
        if norm <= 1e-8 or not self.embeddings:
            return -1.0
        unit_vec = vec / norm
        best = -1.0
        for emb in self.embeddings:
            ref = np.asarray(emb, dtype=np.float32).reshape(-1)
            ref_norm = float(np.linalg.norm(ref))
            if ref_norm <= 1e-8 or ref.shape != unit_vec.shape:
                continue
            sim = float(np.dot(unit_vec, ref / ref_norm))
            if sim > best:
                best = sim
        return best

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": "1.0",
            "label": self.label,
            "model": self.model,
            "cosine_threshold": round(float(self.cosine_threshold), 4),
            "created_utc": self.created_utc,
            "sample_count": self.sample_count,
            "embeddings": [[round(float(v), 6) for v in emb] for emb in self.embeddings],
        }

    def save(self, path: pathlib.Path = DEFAULT_OWNER_PROFILE_PATH) -> pathlib.Path:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(self.to_dict(), indent=2), encoding="utf-8")
        return path

    @classmethod
    def load(cls, path: pathlib.Path = DEFAULT_OWNER_PROFILE_PATH) -> OwnerProfile:
        data = json.loads(path.read_text(encoding="utf-8"))
        raw_embs = data.get("embeddings") or []
        if not raw_embs:
            raise ValueError(f"Owner profile {path} contains no embeddings")
        embs = tuple(tuple(float(v) for v in row) for row in raw_embs)
        return cls(
            label=str(data.get("label") or "you"),
            model=str(data.get("model") or "sface_2021dec"),
            cosine_threshold=float(data.get("cosine_threshold", DEFAULT_OWNER_COSINE_THRESHOLD)),
            created_utc=str(data.get("created_utc") or ""),
            embeddings=embs,
        )

    @classmethod
    def from_embeddings(
        cls,
        vectors: Sequence[Sequence[float] | np.ndarray],
        *,
        label: str = "you",
        model: str = "sface_2021dec",
        cosine_threshold: float = DEFAULT_OWNER_COSINE_THRESHOLD,
    ) -> OwnerProfile:
        normed: list[tuple[float, ...]] = []
        for raw in vectors:
            arr = np.asarray(raw, dtype=np.float32).reshape(-1)
            n = float(np.linalg.norm(arr))
            if n <= 1e-8:
                continue
            unit = arr / n
            normed.append(tuple(float(x) for x in unit.tolist()))
        if not normed:
            raise ValueError("Cannot create OwnerProfile with zero valid embeddings")
        now_iso = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        return cls(
            label=label,
            model=model,
            cosine_threshold=cosine_threshold,
            created_utc=now_iso,
            embeddings=tuple(normed),
        )


def assign_person_identities(
    observations: Sequence[FaceObservation],
    *,
    owner_enrolled: bool,
    owner_threshold: float = DEFAULT_OWNER_COSINE_THRESHOLD,
    guest_max_cosine: float = DEFAULT_GUEST_MAX_COSINE,
    min_guest_face_score: float = DEFAULT_MIN_GUEST_FACE_SCORE,
) -> list[PersonIdentityResult]:
    """Deterministically assign `"you"`, `"guest"`, or `"unverified"` across >= 3 people.

    3-Band Honesty Rules:
      1. If no owner profile is enrolled -> every person is `"unverified"` (`no_owner_profile`).
      2. Among people with a detected face and `owner_similarity >= owner_threshold`,
         ONLY the single highest-scoring person receives `"you"` (`face_match`).
      3. If `"you"` IS confirmed in the same frame, every other person in the frame is
         certainly not `"you"` -> `"guest"` (`face_non_owner` or `other_person_while_owner_present`).
      4. If `"you"` is NOT confirmed in the frame and a face is detected:
         - Low-quality / blurry / angled face (`face_score < min_guest_face_score`) ->
           `"unverified"` (`low_quality_face`)
         - Borderline similarity (`guest_max_cosine <= owner_similarity < owner_threshold`) ->
           `"unverified"` (`ambiguous_face_match`) — prevents calling the owner a guest on
           side-profile or lighting-shifted VGA frames.
         - Clear face with clearly non-owner similarity (`< guest_max_cosine`) ->
           `"guest"` (`face_non_owner`).
      5. People with NO visible face while `"you"` is not confirmed -> `"unverified"` (`no_visible_face`).
    """
    if not observations:
        return []

    if not owner_enrolled:
        return [
            PersonIdentityResult(
                identity="unverified",
                identity_reason="no_owner_profile",
                face_detected=obs.face_detected,
                owner_similarity=None,
            )
            for obs in observations
        ]

    # Pick unique best match for "you"
    best_owner_idx: int | None = None
    best_owner_sim = -1.0
    for idx, obs in enumerate(observations):
        if obs.face_detected and obs.owner_similarity is not None:
            if obs.owner_similarity >= owner_threshold and obs.owner_similarity > best_owner_sim:
                best_owner_sim = obs.owner_similarity
                best_owner_idx = idx

    owner_found = best_owner_idx is not None
    results: list[PersonIdentityResult] = []
    for idx, obs in enumerate(observations):
        sim_rounded = round(float(obs.owner_similarity), 4) if obs.owner_similarity is not None else None
        if idx == best_owner_idx:
            results.append(
                PersonIdentityResult(
                    identity="you",
                    identity_reason="face_match",
                    face_detected=True,
                    owner_similarity=sim_rounded,
                )
            )
        elif owner_found:
            results.append(
                PersonIdentityResult(
                    identity="guest",
                    identity_reason="face_non_owner" if obs.face_detected else "other_person_while_owner_present",
                    face_detected=obs.face_detected,
                    owner_similarity=sim_rounded if obs.face_detected else None,
                )
            )
        elif obs.face_detected:
            if obs.face_score is not None and obs.face_score < min_guest_face_score:
                results.append(
                    PersonIdentityResult(
                        identity="unverified",
                        identity_reason="low_quality_face",
                        face_detected=True,
                        owner_similarity=sim_rounded,
                    )
                )
            elif obs.owner_similarity is not None and obs.owner_similarity >= guest_max_cosine:
                results.append(
                    PersonIdentityResult(
                        identity="unverified",
                        identity_reason="ambiguous_face_match",
                        face_detected=True,
                        owner_similarity=sim_rounded,
                    )
                )
            else:
                results.append(
                    PersonIdentityResult(
                        identity="guest",
                        identity_reason="face_non_owner",
                        face_detected=True,
                        owner_similarity=sim_rounded,
                    )
                )
        else:
            results.append(
                PersonIdentityResult(
                    identity="unverified",
                    identity_reason="no_visible_face",
                    face_detected=False,
                    owner_similarity=None,
                )
            )
    return results


def summarize_identities(results: Sequence[PersonIdentityResult], *, identity_enabled: bool) -> dict[str, Any]:
    """Summarize per-person identity labels into structured MQTT / Silver fields."""
    total_people = len(results)
    owner_detected = any(r.identity == "you" for r in results)
    guest_count = sum(1 for r in results if r.identity == "guest")
    unverified_count = sum(1 for r in results if r.identity == "unverified")
    sims = [r.owner_similarity for r in results if r.owner_similarity is not None]
    max_sim = round(max(sims), 4) if sims else None
    min_guests_implied = max(guest_count, max(0, total_people - 1))
    return {
        "identity_enabled": bool(identity_enabled),
        "owner_detected": owner_detected,
        "owner_max_similarity": max_sim,
        "guest_count": guest_count,
        "unverified_person_count": unverified_count,
        "min_guests_implied": min_guests_implied,
        "person_identities": [r.identity for r in results],
    }


def ensure_opencv_face_models(
    yunet_path: pathlib.Path = DEFAULT_YUNET_PATH,
    sface_path: pathlib.Path = DEFAULT_SFACE_PATH,
    *,
    timeout_s: float = 60.0,
) -> tuple[pathlib.Path, pathlib.Path]:
    """Download official OpenCV Zoo YuNet & SFace ONNX weights once into gitignored vision/models/."""
    for target, url, min_bytes in (
        (yunet_path, YUNET_MODEL_URL, 100_000),
        (sface_path, SFACE_MODEL_URL, 5_000_000),
    ):
        if target.exists() and target.stat().st_size >= min_bytes:
            continue
        target.parent.mkdir(parents=True, exist_ok=True)
        print(f"[IDENTITY] Downloading {target.name} into gitignored {target.parent}...", flush=True)
        tmp_path = target.with_suffix(target.suffix + ".part")
        with requests.get(url, stream=True, timeout=timeout_s) as resp:
            resp.raise_for_status()
            with tmp_path.open("wb") as fh:
                for chunk in resp.iter_content(chunk_size=65536):
                    if chunk:
                        fh.write(chunk)
        if tmp_path.stat().st_size < min_bytes:
            tmp_path.unlink(missing_ok=True)
            raise RuntimeError(f"Downloaded {target.name} appears truncated ({url})")
        tmp_path.replace(target)
        print(
            f"[IDENTITY] Cached {target.name} ({target.stat().st_size / 1_048_576:.2f} MB)",
            flush=True,
        )
    return yunet_path, sface_path


class OpenCvFaceIdentityMatcher:
    """In-RAM OpenCV YuNet + SFace matcher identifying `"you"` vs. `"guest"` across >= 3 people."""

    def __init__(
        self,
        *,
        owner_profile: OwnerProfile | None = None,
        owner_threshold: float | None = None,
        yunet_path: pathlib.Path = DEFAULT_YUNET_PATH,
        sface_path: pathlib.Path = DEFAULT_SFACE_PATH,
        face_score_threshold: float = DEFAULT_YUNET_SCORE_THRESHOLD,
        auto_download: bool = True,
    ) -> None:
        import cv2

        if auto_download:
            yunet_path, sface_path = ensure_opencv_face_models(yunet_path, sface_path)
        if not yunet_path.exists() or not sface_path.exists():
            raise FileNotFoundError(
                f"OpenCV face models not found ({yunet_path}, {sface_path}); run vision/enroll_owner.py first."
            )

        self._cv2 = cv2
        self._yunet_path = yunet_path
        self._sface_path = sface_path
        self.owner_profile = owner_profile
        self.face_score_threshold = face_score_threshold
        self.owner_threshold = (
            float(owner_threshold)
            if owner_threshold is not None
            else (owner_profile.cosine_threshold if owner_profile else DEFAULT_OWNER_COSINE_THRESHOLD)
        )

        self._detector = cv2.FaceDetectorYN.create(
            str(yunet_path),
            "",
            (320, 320),
            score_threshold=face_score_threshold,
            nms_threshold=0.3,
            top_k=50,
        )
        self._recognizer = cv2.FaceRecognizerSF.create(str(sface_path), "")

    @staticmethod
    def _pil_to_bgr(image: Image.Image) -> np.ndarray:
        rgb = np.asarray(image.convert("RGB"), dtype=np.uint8)
        return np.ascontiguousarray(rgb[:, :, ::-1])

    def detect_faces_bgr(self, bgr: np.ndarray) -> np.ndarray:
        """Run YuNet on a BGR numpy image; returns (N, 15) float32 array (or empty (0, 15))."""
        h, w = bgr.shape[:2]
        if h < 20 or w < 20:
            return np.empty((0, 15), dtype=np.float32)
        self._detector.setInputSize((w, h))
        _ret, faces = self._detector.detect(bgr)
        if faces is None or len(faces) == 0:
            return np.empty((0, 15), dtype=np.float32)
        return np.asarray(faces, dtype=np.float32)

    def extract_embedding_from_face(self, bgr: np.ndarray, face_row: np.ndarray) -> np.ndarray:
        """Align face via 5-point landmarks and compute unit-normalized 128-D SFace embedding."""
        aligned = self._recognizer.alignCrop(bgr, face_row)
        feat = self._recognizer.feature(aligned)
        vec = np.asarray(feat, dtype=np.float32).reshape(-1)
        norm = float(np.linalg.norm(vec))
        if norm > 1e-8:
            vec = vec / norm
        return vec

    def detect_primary_face_and_embedding(
        self, image: Image.Image
    ) -> tuple[float, tuple[int, int, int, int], np.ndarray] | None:
        """Detect the largest/highest-confidence face in an image for enrollment."""
        bgr = self._pil_to_bgr(image)
        faces = self.detect_faces_bgr(bgr)
        if len(faces) == 0:
            return None
        # Prefer largest * confidence face when enrolling a single person
        best_idx = int(
            np.argmax([float(f[2]) * float(f[3]) * float(f[14]) for f in faces])
        )
        face = faces[best_idx]
        emb = self.extract_embedding_from_face(bgr, face)
        bbox = (int(face[0]), int(face[1]), int(face[2]), int(face[3]))
        return float(face[14]), bbox, emb

    def _match_face_to_person_crop(
        self, bgr_full: np.ndarray, cx: float, cy: float, bw: float, bh: float
    ) -> tuple[np.ndarray, np.ndarray] | None:
        """Crop the upper-body/head region of one YOLO person box and return (crop_bgr, best_face)."""
        img_h, img_w = bgr_full.shape[:2]
        x1 = (cx - bw / 2.0) * img_w
        y1 = (cy - bh / 2.0) * img_h
        x2 = (cx + bw / 2.0) * img_w
        y2 = (cy + bh / 2.0) * img_h

        box_w = max(1.0, x2 - x1)
        box_h = max(1.0, y2 - y1)

        # Upper 68% covers head + shoulders cleanly even on partial/seated people; slight 10% padding
        pad_x = 0.10 * box_w
        pad_top = 0.12 * box_h
        crop_x1 = max(0, int(round(x1 - pad_x)))
        crop_y1 = max(0, int(round(y1 - pad_top)))
        crop_x2 = min(img_w, int(round(x2 + pad_x)))
        crop_y2 = min(img_h, int(round(y1 + 0.68 * box_h)))
        if (crop_x2 - crop_x1) < 24 or (crop_y2 - crop_y1) < 24:
            return None

        crop = np.ascontiguousarray(bgr_full[crop_y1:crop_y2, crop_x1:crop_x2])
        faces = self.detect_faces_bgr(crop)
        if len(faces) == 0:
            return None

        # When >= 3 people sit close together, select the face closest to this person's upper-center
        target_x = (crop_x2 - crop_x1) * 0.50
        target_y = (crop_y2 - crop_y1) * 0.30
        best_face = min(
            faces,
            key=lambda f: ((f[0] + f[2] * 0.5 - target_x) ** 2 + (f[1] + f[3] * 0.5 - target_y) ** 2),
        )
        return crop, best_face

    def classify_person_boxes(
        self,
        image: Image.Image,
        person_boxes: Sequence[tuple[float, float, float, float]],
    ) -> list[PersonIdentityResult]:
        """Classify a list of normalized YOLO person boxes `(cx, cy, w, h)` in RAM."""
        if not person_boxes:
            return []

        bgr_full = self._pil_to_bgr(image)
        img_h, img_w = bgr_full.shape[:2]

        # Also run one fast full-frame YuNet pass (<4 ms) as fallback for close-up / edge-cropped heads
        full_faces = self.detect_faces_bgr(bgr_full)

        observations: list[FaceObservation] = []
        for cx, cy, bw, bh in person_boxes:
            crop_hit = self._match_face_to_person_crop(bgr_full, cx, cy, bw, bh)
            face_bgr: np.ndarray | None = None
            face_row: np.ndarray | None = None

            if crop_hit is not None:
                face_bgr, face_row = crop_hit
            elif len(full_faces) > 0:
                # Fallback: check if any full-frame face center falls inside this YOLO person box
                px1 = (cx - bw / 2.0) * img_w
                py1 = (cy - bh / 2.0) * img_h
                px2 = (cx + bw / 2.0) * img_w
                py2 = (cy + bh / 2.0) * img_h
                candidates = [
                    f
                    for f in full_faces
                    if px1 <= (f[0] + f[2] * 0.5) <= px2 and py1 <= (f[1] + f[3] * 0.5) <= py2
                ]
                if candidates:
                    target_x = cx * img_w
                    target_y = (cy - bh * 0.25) * img_h
                    face_row = min(
                        candidates,
                        key=lambda f: ((f[0] + f[2] * 0.5 - target_x) ** 2 + (f[1] + f[3] * 0.5 - target_y) ** 2),
                    )
                    face_bgr = bgr_full

            if face_bgr is None or face_row is None:
                observations.append(FaceObservation(face_detected=False))
                continue

            face_score = float(face_row[14])
            if self.owner_profile is None:
                observations.append(
                    FaceObservation(face_detected=True, owner_similarity=None, face_score=face_score)
                )
            else:
                emb = self.extract_embedding_from_face(face_bgr, face_row)
                sim = self.owner_profile.max_cosine_similarity(emb)
                observations.append(
                    FaceObservation(face_detected=True, owner_similarity=sim, face_score=face_score)
                )

        return assign_person_identities(
            observations,
            owner_enrolled=self.owner_profile is not None,
            owner_threshold=self.owner_threshold,
        )
