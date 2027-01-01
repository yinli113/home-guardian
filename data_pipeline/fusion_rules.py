#!/usr/bin/env python3
"""TillYes Home Guardian — Phase 6 Transparent Rule-Based Multimodal Sensor Fusion.

Single source of truth for deterministic, explainable sensor fusion rules shared
between:
  - Real-time 4 Hz SSE tracker (`dashboard/csi_room_map_server.py`)
  - Batch DuckDB Gold layer (`data_pipeline/transform.sql` ->
    `gold.fused_home_timeline`, `gold.fused_room_episodes`,
    `gold.fusion_ablation_summary`)

Design principles (per AGENTS.md §4 & Phase 6 specification):
  1. Zero fabricated confidence percentages: outputs discrete, auditable
     `evidence_tier`, `decision_rule`, `supporting_modalities`, and
     `conflicting_modalities`.
  2. Honest node availability: offline or warmup sensors are tracked explicitly
     and never penalized or treated as "room confirmed empty".
  3. Environmental context awareness: dark/dim light (< 20 lux) marks `cam_yolo`
     as context-degraded so PIR + ultrasonic + Wi-Fi CSI retain full authority.
     Even in lit rooms, `cam_yolo` is asymmetric confirmatory (positive confirms,
     negative never vetoes physical sensors).
  4. Topology-aware RF physics (`link_topology`):
     - `'router_anchored'` (current router -> bedroom/bathroom CSI): subject to
       Shared-Router-Apex disambiguation and Living Room corridor-bleed
       suppression (single primary occupant baseline).
     - `'peer_local'` (future/prototyped dedicated ESP32 TX -> RX link inside
       one room or doorway, or wall-stopped mmWave radar): independent room-local
       evidence, never dismissed as Living Room corridor bleed, unlocking true
       concurrent multi-room sensing without schema rewrites.
"""

from __future__ import annotations

import dataclasses
from typing import Any

FUSION_SPEC_VERSION = "1.0"

# Shared timing & environmental thresholds (mirrored identically in transform.sql)
LUX_PITCH_DARK_MAX = 5.0
LUX_DIM_MAX = 20.0
LUX_MODERATE_MAX = 80.0

SENSOR01_FRESH_S = 5.0
CSI_FRESH_S = 3.0
PIR_CAUSAL_HOLD_S = 2.0
VISION_CAUSAL_HOLD_S = 5.0
ROUTER_APEX_WINDOW_S = 1.0
CSI_STATIONARY_HOLD_WINDOW_S = 30.0

LINK_TOPOLOGY_ROUTER = "router_anchored"
LINK_TOPOLOGY_PEER_LOCAL = "peer_local"
LINK_TOPOLOGY_MMWAVE = "mmwave_radar"


def classify_lighting_regime(light_lux: float | None) -> str:
    """Classify ambient illuminance into transparent qualitative lighting bands."""
    if light_lux is None:
        return "UNKNOWN"
    if light_lux < LUX_PITCH_DARK_MAX:
        return "PITCH_DARK"
    if light_lux < LUX_DIM_MAX:
        return "DIM"
    if light_lux < LUX_MODERATE_MAX:
        return "MODERATE"
    return "LIT"


def is_router_anchored(link_topology: str | None) -> bool:
    """Return True if a CSI link spans the shared router corridor."""
    if not link_topology:
        return True
    return link_topology.strip().lower() == LINK_TOPOLOGY_ROUTER


@dataclasses.dataclass(frozen=True)
class FusionInputs:
    """Normalized causal inputs for a single 1-second (or live real-time) slice."""

    # Node availability (LWT + packet freshness)
    lr_online: bool = False
    cam_online: bool = False
    bed_online: bool = False
    bath_online: bool = False

    # Living room sensor01 modalities (non-warmup, causal hold applied upstream)
    lr_pir: bool = False
    lr_ultrasonic_near: bool = False
    lr_acoustic_real: bool = False
    lr_lux_change: bool = False
    lr_light_lux: float | None = None
    lr_csi_active: bool = False  # optional livingroom-local CSI link

    # Living room cam01 (asymmetric confirmatory, causal 5 s lookback)
    cam_person_confirmed: bool = False
    cam_checked_no_person: bool = False
    cam_person_count: int = 0

    # Bedroom CSI (csi01 or peer_local / mmWave room-local node)
    bed_topology: str = LINK_TOPOLOGY_ROUTER
    bed_motion: bool = False
    bed_motion_recent_1s: bool = False
    bed_direct_los: bool = False
    bed_stationary: bool = False
    bed_clean_entry_30s: bool = False

    # Bathroom CSI (csi02 or peer_local / mmWave room-local node)
    bath_topology: str = LINK_TOPOLOGY_ROUTER
    bath_motion: bool = False
    bath_motion_recent_1s: bool = False
    bath_direct_los: bool = False
    bath_stationary: bool = False
    bath_clean_entry_30s: bool = False


@dataclasses.dataclass(frozen=True)
class FusionDecision:
    """Transparent, auditable output of the rule-based multimodal fusion engine."""

    dominant_room: str
    fusion_state: str
    evidence_tier: str
    decision_rule: str
    lighting_regime: str
    vision_context_degraded: bool
    available_modalities: tuple[str, ...]
    supporting_modalities: tuple[str, ...]
    conflicting_modalities: tuple[str, ...]
    corridor_bleed_suppressed: bool
    shared_router_apex: bool
    spec_version: str = FUSION_SPEC_VERSION

    def to_dict(self) -> dict[str, Any]:
        return {
            "spec_version": self.spec_version,
            "dominant_room": self.dominant_room,
            "fusion_state": self.fusion_state,
            "evidence_tier": self.evidence_tier,
            "decision_rule": self.decision_rule,
            "lighting_regime": self.lighting_regime,
            "vision_context_degraded": self.vision_context_degraded,
            "available_modalities": list(self.available_modalities),
            "supporting_modalities": list(self.supporting_modalities),
            "conflicting_modalities": list(self.conflicting_modalities),
            "corridor_bleed_suppressed": self.corridor_bleed_suppressed,
            "shared_router_apex": self.shared_router_apex,
        }


def _csi_tag(room: str, *, motion: bool, direct_los: bool, router_anchored: bool) -> str:
    prefix = "csi_router" if router_anchored else "csi_local"
    if motion:
        return f"{room}:{prefix}_direct_los" if direct_los else f"{room}:{prefix}_motion"
    return f"{room}:{prefix}_stationary"


def _bleed_tag(room: str, *, motion: bool) -> str:
    return f"{room}:csi_router_motion_bleed" if motion else f"{room}:csi_router_stationary_bleed"


def evaluate_fusion_snapshot(inp: FusionInputs) -> FusionDecision:
    """Evaluate ordered transparent fusion rules R0..R10 on normalized sensor inputs.

    This function is mirrored 1-to-1 in `data_pipeline/transform.sql`
    (`gold.fused_home_timeline`). Keep rule ordering and string tags strictly
    identical so batch analytics and real-time visualization never diverge.
    """
    lighting_regime = classify_lighting_regime(inp.lr_light_lux)
    vision_context_degraded = (not inp.cam_online) or (lighting_regime in ("PITCH_DARK", "DIM"))

    bed_router = is_router_anchored(inp.bed_topology)
    bath_router = is_router_anchored(inp.bath_topology)

    avail: list[str] = []
    if inp.lr_online:
        avail.extend(["livingroom:pir", "livingroom:ultrasonic", "livingroom:acoustic", "livingroom:lux"])
    if inp.cam_online:
        avail.append("livingroom:cam_yolo_degraded" if vision_context_degraded else "livingroom:cam_yolo")
    if inp.bed_online:
        avail.append("bedroom:csi_router" if bed_router else "bedroom:csi_local")
    if inp.bath_online:
        avail.append("bathroom:csi_router" if bath_router else "bathroom:csi_local")
    avail_t = tuple(avail)

    # R0: No healthy online sensors reporting
    if not (inp.lr_online or inp.cam_online or inp.bed_online or inp.bath_online):
        return FusionDecision(
            dominant_room="unknown",
            fusion_state="NO_DATA",
            evidence_tier="NO_SENSORS_ONLINE",
            decision_rule="R0_NO_HEALTHY_SENSORS",
            lighting_regime=lighting_regime,
            vision_context_degraded=vision_context_degraded,
            available_modalities=avail_t,
            supporting_modalities=(),
            conflicting_modalities=(),
            corridor_bleed_suppressed=False,
            shared_router_apex=False,
        )

    # Living room active modalities (ordered deterministically)
    lr_active: list[str] = []
    if inp.cam_person_confirmed:
        lr_active.append("livingroom:cam_yolo")
    if inp.lr_pir:
        lr_active.append("livingroom:pir")
    if inp.lr_ultrasonic_near:
        lr_active.append("livingroom:ultrasonic")
    if inp.lr_acoustic_real:
        lr_active.append("livingroom:acoustic")
    if inp.lr_csi_active:
        lr_active.append("livingroom:wifi_csi")

    lr_non_vision_count = (
        int(inp.lr_pir) + int(inp.lr_ultrasonic_near) + int(inp.lr_acoustic_real) + int(inp.lr_csi_active)
    )
    lr_strong_present = inp.cam_person_confirmed or inp.lr_pir or inp.lr_ultrasonic_near or inp.lr_csi_active

    bed_active = inp.bed_motion or inp.bed_stationary
    bath_active = inp.bath_motion or inp.bath_stationary

    bed_bleed = bed_router and bed_active
    bath_bleed = bath_router and bath_active

    bed_local_active = (not bed_router) and bed_active
    bath_local_active = (not bath_router) and bath_active

    bed_mot_1s = inp.bed_motion or inp.bed_motion_recent_1s
    bath_mot_1s = inp.bath_motion or inp.bath_motion_recent_1s

    both_router_motion = (
        bed_router
        and bath_router
        and ((inp.bed_motion and bath_mot_1s) or (inp.bath_motion and bed_mot_1s))
    )

    def _router_bleed_conflicts() -> list[str]:
        out: list[str] = []
        if bed_bleed:
            out.append(_bleed_tag("bedroom", motion=inp.bed_motion))
        if bath_bleed:
            out.append(_bleed_tag("bathroom", motion=inp.bath_motion))
        return out

    def _vision_neg_conflict() -> list[str]:
        if inp.cam_checked_no_person and not inp.cam_person_confirmed and not vision_context_degraded:
            return ["livingroom:cam_yolo_negative"]
        return []

    # R1_MULTI: Concurrent activity across >= 2 independent room-local links
    # (Only fires when peer_local / mmWave links are present — never on router-anchored bleed)
    local_room_count = int(lr_strong_present) + int(bed_local_active) + int(bath_local_active)
    if local_room_count >= 2:
        supp = list(lr_active)
        if bed_local_active:
            supp.append(_csi_tag("bedroom", motion=inp.bed_motion, direct_los=inp.bed_direct_los, router_anchored=False))
        if bath_local_active:
            supp.append(
                _csi_tag("bathroom", motion=inp.bath_motion, direct_los=inp.bath_direct_los, router_anchored=False)
            )
        conflicts = _router_bleed_conflicts()
        return FusionDecision(
            dominant_room="multi_room",
            fusion_state="OCCUPIED_MULTI_ROOM",
            evidence_tier="CORROBORATED_MULTIMODAL",
            decision_rule="R1_MULTI_ROOM_LOCAL_CONCURRENT",
            lighting_regime=lighting_regime,
            vision_context_degraded=vision_context_degraded,
            available_modalities=avail_t,
            supporting_modalities=tuple(supp),
            conflicting_modalities=tuple(conflicts),
            corridor_bleed_suppressed=bool(conflicts),
            shared_router_apex=False,
        )

    # R1: Living Room Vision Confirmed (asymmetric high-precision confirmation)
    if inp.cam_person_confirmed:
        conflicts = _router_bleed_conflicts()
        return FusionDecision(
            dominant_room="livingroom",
            fusion_state="OCCUPIED_CONFIRMED",
            evidence_tier="CORROBORATED_MULTIMODAL" if lr_non_vision_count >= 1 else "STRONG_SINGLE_MODALITY",
            decision_rule="R1_LR_VISION_CONFIRMED",
            lighting_regime=lighting_regime,
            vision_context_degraded=vision_context_degraded,
            available_modalities=avail_t,
            supporting_modalities=tuple(lr_active),
            conflicting_modalities=tuple(conflicts),
            corridor_bleed_suppressed=bool(conflicts),
            shared_router_apex=False,
        )

    # R2: Living Room Multimodal Agreement (>= 2 Living Room physical modalities)
    if lr_non_vision_count >= 2:
        bleed = _router_bleed_conflicts()
        conflicts = bleed + _vision_neg_conflict()
        return FusionDecision(
            dominant_room="livingroom",
            fusion_state="OCCUPIED_ACTIVE" if inp.lr_pir else "OCCUPIED_STATIONARY",
            evidence_tier="CORROBORATED_MULTIMODAL",
            decision_rule="R2_LR_MULTIMODAL",
            lighting_regime=lighting_regime,
            vision_context_degraded=vision_context_degraded,
            available_modalities=avail_t,
            supporting_modalities=tuple(lr_active),
            conflicting_modalities=tuple(conflicts),
            corridor_bleed_suppressed=bool(bleed),
            shared_router_apex=False,
        )

    # R3: Shared-Router-Apex (both router-anchored CSI beams show motion simultaneously)
    if both_router_motion:
        supp = list(lr_active)
        supp.append(_csi_tag("bedroom", motion=True, direct_los=inp.bed_direct_los, router_anchored=True))
        supp.append(_csi_tag("bathroom", motion=True, direct_los=inp.bath_direct_los, router_anchored=True))
        conflicts = _vision_neg_conflict()
        return FusionDecision(
            dominant_room="livingroom_router_zone",
            fusion_state="ACTIVE_CORRIDOR_APEX",
            evidence_tier="CORROBORATED_MULTIMODAL" if (lr_strong_present or lr_non_vision_count >= 1) else "STRONG_SINGLE_MODALITY",
            decision_rule="R3_SHARED_ROUTER_APEX",
            lighting_regime=lighting_regime,
            vision_context_degraded=vision_context_degraded,
            available_modalities=avail_t,
            supporting_modalities=tuple(supp),
            conflicting_modalities=tuple(conflicts),
            corridor_bleed_suppressed=True,
            shared_router_apex=True,
        )

    # R4 / R4b: Living Room PIR Priority (single Living Room motion sensor)
    if inp.lr_pir:
        bleed = _router_bleed_conflicts()
        conflicts = bleed + _vision_neg_conflict()
        return FusionDecision(
            dominant_room="livingroom",
            fusion_state="OCCUPIED_MOTION",
            evidence_tier="STRONG_SINGLE_MODALITY",
            decision_rule="R4b_LR_PIR_SUPPRESSES_CSI_BLEED" if bleed else "R4_LR_PIR_PRIORITY",
            lighting_regime=lighting_regime,
            vision_context_degraded=vision_context_degraded,
            available_modalities=avail_t,
            supporting_modalities=tuple(lr_active),
            conflicting_modalities=tuple(conflicts),
            corridor_bleed_suppressed=bool(bleed),
            shared_router_apex=False,
        )

    # R5 / R5b: Living Room Stationary Near-Zone (recovers PIR stationary blind spot)
    if inp.lr_ultrasonic_near or inp.lr_csi_active:
        bleed = _router_bleed_conflicts()
        conflicts = bleed + _vision_neg_conflict()
        return FusionDecision(
            dominant_room="livingroom",
            fusion_state="OCCUPIED_STATIONARY",
            evidence_tier="STRONG_SINGLE_MODALITY",
            decision_rule="R5b_LR_STATIONARY_SUPPRESSES_CSI_BLEED" if bleed else "R5_LR_STATIONARY_NEAR",
            lighting_regime=lighting_regime,
            vision_context_degraded=vision_context_degraded,
            available_modalities=avail_t,
            supporting_modalities=tuple(lr_active),
            conflicting_modalities=tuple(conflicts),
            corridor_bleed_suppressed=bool(bleed),
            shared_router_apex=False,
        )

    # R6 / R7: Exclusive Bedroom or Bathroom CSI Motion (prefer peer_local over router_anchored if hybrid)
    bed_motion_priority = inp.bed_motion and (not inp.bath_motion or (not bed_router and bath_router))
    bath_motion_priority = inp.bath_motion and not bed_motion_priority

    if bed_motion_priority:
        supp = [_csi_tag("bedroom", motion=True, direct_los=inp.bed_direct_los, router_anchored=bed_router)]
        conflicts: list[str] = []
        if bed_router and not inp.lr_online:
            conflicts.append("livingroom:sensor01_offline_corridor_unverified")
        if bath_bleed:
            conflicts.append(_bleed_tag("bathroom", motion=inp.bath_motion))
        tier = "STRONG_SINGLE_MODALITY" if (not bed_router or inp.lr_online) else "WEAK_OR_AMBIGUOUS"
        return FusionDecision(
            dominant_room="bedroom",
            fusion_state="OCCUPIED_MOTION_LOS" if inp.bed_direct_los else "OCCUPIED_MOTION",
            evidence_tier=tier,
            decision_rule="R6_BEDROOM_CSI_MOTION",
            lighting_regime=lighting_regime,
            vision_context_degraded=vision_context_degraded,
            available_modalities=avail_t,
            supporting_modalities=tuple(supp),
            conflicting_modalities=tuple(conflicts),
            corridor_bleed_suppressed=bath_bleed,
            shared_router_apex=False,
        )

    if bath_motion_priority:
        supp = [_csi_tag("bathroom", motion=True, direct_los=inp.bath_direct_los, router_anchored=bath_router)]
        conflicts = []
        if bath_router and not inp.lr_online:
            conflicts.append("livingroom:sensor01_offline_corridor_unverified")
        if bed_bleed:
            conflicts.append(_bleed_tag("bedroom", motion=inp.bed_motion))
        tier = "STRONG_SINGLE_MODALITY" if (not bath_router or inp.lr_online) else "WEAK_OR_AMBIGUOUS"
        return FusionDecision(
            dominant_room="bathroom",
            fusion_state="OCCUPIED_MOTION_LOS" if inp.bath_direct_los else "OCCUPIED_MOTION",
            evidence_tier=tier,
            decision_rule="R7_BATHROOM_CSI_MOTION",
            lighting_regime=lighting_regime,
            vision_context_degraded=vision_context_degraded,
            available_modalities=avail_t,
            supporting_modalities=tuple(supp),
            conflicting_modalities=tuple(conflicts),
            corridor_bleed_suppressed=bed_bleed,
            shared_router_apex=False,
        )

    # R8a / R8b: CSI Stationary Hold (confirmed by recent clean entry or peer_local topology)
    bed_stat_held = inp.bed_stationary and ((not bed_router) or inp.bed_clean_entry_30s)
    bath_stat_held = inp.bath_stationary and ((not bath_router) or inp.bath_clean_entry_30s)

    if bed_stat_held and not bath_stat_held:
        conflicts = ["bathroom:csi_stationary_overlap"] if inp.bath_stationary else []
        return FusionDecision(
            dominant_room="bedroom",
            fusion_state="OCCUPIED_STATIONARY",
            evidence_tier="STRONG_SINGLE_MODALITY" if not bed_router else "WEAK_OR_AMBIGUOUS",
            decision_rule="R8a_BEDROOM_CSI_STATIONARY_HOLD",
            lighting_regime=lighting_regime,
            vision_context_degraded=vision_context_degraded,
            available_modalities=avail_t,
            supporting_modalities=(
                _csi_tag("bedroom", motion=False, direct_los=False, router_anchored=bed_router),
            ),
            conflicting_modalities=tuple(conflicts),
            corridor_bleed_suppressed=False,
            shared_router_apex=False,
        )

    if bath_stat_held and not bed_stat_held:
        conflicts = ["bedroom:csi_stationary_overlap"] if inp.bed_stationary else []
        return FusionDecision(
            dominant_room="bathroom",
            fusion_state="OCCUPIED_STATIONARY",
            evidence_tier="STRONG_SINGLE_MODALITY" if not bath_router else "WEAK_OR_AMBIGUOUS",
            decision_rule="R8b_BATHROOM_CSI_STATIONARY_HOLD",
            lighting_regime=lighting_regime,
            vision_context_degraded=vision_context_degraded,
            available_modalities=avail_t,
            supporting_modalities=(
                _csi_tag("bathroom", motion=False, direct_los=False, router_anchored=bath_router),
            ),
            conflicting_modalities=tuple(conflicts),
            corridor_bleed_suppressed=False,
            shared_router_apex=False,
        )

    # R8c: Uncorroborated CSI Stationary Drift Candidate (quarantines classic-ESP32 drift)
    if inp.bed_stationary or inp.bath_stationary:
        supp = []
        if inp.bed_stationary:
            supp.append(_csi_tag("bedroom", motion=False, direct_los=False, router_anchored=bed_router))
        if inp.bath_stationary:
            supp.append(_csi_tag("bathroom", motion=False, direct_los=False, router_anchored=bath_router))
        return FusionDecision(
            dominant_room="ambiguous",
            fusion_state="CSI_STATIC_DRIFT_CANDIDATE",
            evidence_tier="WEAK_OR_AMBIGUOUS",
            decision_rule="R8c_CSI_STATIC_DRIFT_CANDIDATE",
            lighting_regime=lighting_regime,
            vision_context_degraded=vision_context_degraded,
            available_modalities=avail_t,
            supporting_modalities=tuple(supp),
            conflicting_modalities=("csi:uncorroborated_static_drift",),
            corridor_bleed_suppressed=False,
            shared_router_apex=False,
        )

    # R9: Isolated Living Room Acoustic or Ambient Light Change
    if inp.lr_acoustic_real or inp.lr_lux_change:
        supp = []
        if inp.lr_acoustic_real:
            supp.append("livingroom:acoustic")
        if inp.lr_lux_change:
            supp.append("livingroom:lux_change")
        return FusionDecision(
            dominant_room="livingroom",
            fusion_state="AMBIENT_CANDIDATE",
            evidence_tier="WEAK_OR_AMBIGUOUS",
            decision_rule="R9_AMBIENT_OR_ACOUSTIC_ONLY",
            lighting_regime=lighting_regime,
            vision_context_degraded=vision_context_degraded,
            available_modalities=avail_t,
            supporting_modalities=tuple(supp),
            conflicting_modalities=tuple(_vision_neg_conflict()),
            corridor_bleed_suppressed=False,
            shared_router_apex=False,
        )

    # R10: All Online Modalities Quiet
    return FusionDecision(
        dominant_room="none",
        fusion_state="QUIET",
        evidence_tier="QUIET",
        decision_rule="R10_ALL_ONLINE_QUIET",
        lighting_regime=lighting_regime,
        vision_context_degraded=vision_context_degraded,
        available_modalities=avail_t,
        supporting_modalities=(),
        conflicting_modalities=(),
        corridor_bleed_suppressed=False,
        shared_router_apex=False,
    )
