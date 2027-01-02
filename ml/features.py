#!/usr/bin/env python3
"""TillYes Home Guardian — Phase 7 Strictly Causal Windowed Feature Extraction.

Builds aligned 1-second feature rows for labeled ground-truth intervals from
local DuckDB Silver tables (`silver.sensor_readings`, `silver.csi_readings`,
`silver.vision_detections`) with strict engineering guarantees:

1. **Zero future lookahead (100% causal):**
   Every baseline and sliding-window aggregation at target second `t` reads ONLY
   sensor packets with timestamp `<= t` (trailing 1 s / 3 s / 5 s signal windows
   and trailing 150 s quiet baselines). Mutating any packet at `> t` cannot alter
   any feature row at `<= t`.
2. **Short window budget (<= 5 s):**
   All signal windows (1 s, 3 s, 5 s) stay well below the ~23 s inter-scenario
   gaps in guided walk-tests so features never bleed across adjacent scenarios.
3. **Cross-day / cross-placement invariance:**
   Avoids raw absolute `rssi_dbm` or raw absolute `light_lux` as model inputs
   (which shift with daytime sun or antenna angle), using causal baseline-relative
   z-scores, ratios, rolling spans, and relative changes instead.
4. **Explicit missingness & modality masks:**
   Ultrasonic out-of-range (`NULL`) is encoded via valid-rate & closeness features
   rather than zero-imputing distance. `camera_free` strictly excludes all `cam_*`
   columns.
"""

from __future__ import annotations

import pathlib
import sys
from typing import Any

import numpy as np
import pandas as pd

REPO_ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from data_pipeline.build_medallion import DEFAULT_DB_PATH, connect_with_retry  # noqa: E402

# Causal trailing baseline horizon (matches Silver's ~2.5 min quiet anchor, strictly backward-only)
BASELINE_LOOKBACK_S = 150.0
WALL_BASELINE_FALLBACK_CM = 225.0
NEAR_ZONE_MARGIN_CM = 35.0
CSI_MAD_FLOOR = 0.008
CSI_RATIO_BASE_FLOOR = 0.010

# Canonical feature groups — explicit, auditable, zero hidden vision leaks
SENSOR01_FEATURES: tuple[str, ...] = (
    "lr_pir_1s",
    "lr_pir_duty_3s",
    "lr_pir_duty_5s",
    "lr_pir_edges_5s",
    "lr_us_valid_rate_3s",
    "lr_us_valid_rate_5s",
    "lr_us_near_rate_3s",
    "lr_us_near_rate_5s",
    "lr_us_closeness_max_5s",
    "lr_us_dist_std_5s",
    "lr_sound_excess_max_3s",
    "lr_sound_excess_max_5s",
    "lr_sound_std_5s",
    "lr_lux_rel_change_3s",
    "lr_lux_rel_change_5s",
)

CSI_FEATURES: tuple[str, ...] = (
    "csi_frames_rate_3s",
    "csi_instant_z_mean_1s",
    "csi_instant_z_max_3s",
    "csi_instant_z_mean_5s",
    "csi_instant_z_max_5s",
    "csi_instant_z_std_5s",
    "csi_instant_ratio_max_5s",
    "csi_static_z_mean_1s",
    "csi_static_z_mean_3s",
    "csi_static_z_mean_5s",
    "csi_static_z_max_5s",
    "csi_static_ratio_mean_5s",
    "csi_rssi_abs_dev_max_5s",
    "csi_rssi_span_3s",
    "csi_rssi_span_5s",
    "csi_band_motion_std_5s",
    "csi_sc_std_change_5s",
)

VISION_FEATURES: tuple[str, ...] = (
    "cam_person_5s",
    "cam_max_conf_5s",
    "cam_person_count_5s",
    "cam_checked_no_person_5s",
    "cam_online",
)

FEATURE_SETS: dict[str, tuple[str, ...]] = {
    "full_multimodal": SENSOR01_FEATURES + CSI_FEATURES + VISION_FEATURES,
    "camera_free": SENSOR01_FEATURES + CSI_FEATURES,
    "sensor01_only": SENSOR01_FEATURES,
    "csi_only": CSI_FEATURES,
    "vision_only": VISION_FEATURES,
}

METADATA_COLUMNS: tuple[str, ...] = (
    "bucket_ts",
    "session_id",
    "scenario_code",
    "expected_room",
    "expected_occupied",
    "expected_motion",
    "lighting_condition",
    "lighting_regime",
    "lr_light_lux",
    "link_topology",
    "rule_dominant_room",
    "rule_fusion_state",
    "rule_decision_rule",
    "rule_pred_occupied",
    "rule_pred_room",
)


def select_feature_columns(feature_set: str) -> list[str]:
    """Return ordered feature column names for a named ablation feature set."""
    if feature_set not in FEATURE_SETS:
        raise ValueError(f"Unknown feature_set '{feature_set}'. Valid: {', '.join(FEATURE_SETS)}")
    cols = list(FEATURE_SETS[feature_set])
    if feature_set == "camera_free":
        leaked = [c for c in cols if c.startswith("cam_")]
        if leaked:  # pragma: no cover - defensive invariant
            raise AssertionError(f"Vision columns leaked into camera_free: {leaked}")
    return cols


def _to_epoch_s(series: pd.Series) -> np.ndarray:
    """Convert timezone-aware or naive pandas timestamp Series to float64 UTC seconds."""
    if len(series) == 0:
        return np.empty(0, dtype=np.float64)
    dt = pd.to_datetime(series, utc=True)
    # pandas 3.x may use datetime64[us, UTC] or datetime64[ns, UTC]; cast cleanly via ns
    return dt.astype("datetime64[ns, UTC]").astype(np.int64).to_numpy(dtype=np.float64) / 1e9


def _compute_causal_csi_series(csi_df: pd.DataFrame) -> pd.DataFrame:
    """Attach strictly causal trailing quiet-baseline z-scores & ratios to raw CSI packets.

    For row `i` at timestamp `t_i`, baselines use ONLY rows `j` with
    `t_i - BASELINE_LOOKBACK_S <= t_j <= t_i` (zero future lookahead).
    """
    if csi_df.empty:
        return csi_df.copy()

    df = csi_df.sort_values("ts_s", kind="mergesort").reset_index(drop=True)
    ts = df["ts_s"].to_numpy(dtype=np.float64)
    inst = df["instant_delta"].to_numpy(dtype=np.float64)
    stat = df["static_delta"].to_numpy(dtype=np.float64)
    rssi = df["rssi_dbm"].to_numpy(dtype=np.float64)

    n = len(df)
    inst_z = np.full(n, np.nan, dtype=np.float64)
    inst_ratio = np.full(n, np.nan, dtype=np.float64)
    stat_z = np.full(n, np.nan, dtype=np.float64)
    stat_ratio = np.full(n, np.nan, dtype=np.float64)
    rssi_dev = np.full(n, np.nan, dtype=np.float64)

    left = 0
    for i in range(n):
        t_min = ts[i] - BASELINE_LOOKBACK_S
        while left < i and ts[left] < t_min:
            left += 1
        sl = slice(left, i + 1)

        w_inst = inst[sl]
        w_inst = w_inst[np.isfinite(w_inst)]
        if w_inst.size > 0 and np.isfinite(inst[i]):
            b_inst = float(np.quantile(w_inst, 0.35))
            mad_inst = float(np.median(np.abs(w_inst - b_inst)))
            inst_z[i] = (inst[i] - b_inst) / max(1.4826 * mad_inst, CSI_MAD_FLOOR)
            inst_ratio[i] = inst[i] / max(b_inst, CSI_RATIO_BASE_FLOOR)

        w_stat = stat[sl]
        w_stat = w_stat[np.isfinite(w_stat)]
        if w_stat.size > 0 and np.isfinite(stat[i]):
            b_stat = float(np.quantile(w_stat, 0.35))
            mad_stat = float(np.median(np.abs(w_stat - b_stat)))
            stat_z[i] = (stat[i] - b_stat) / max(1.4826 * mad_stat, CSI_MAD_FLOOR)
            stat_ratio[i] = stat[i] / max(b_stat, CSI_RATIO_BASE_FLOOR)

        w_rssi = rssi[sl]
        w_rssi = w_rssi[np.isfinite(w_rssi)]
        if w_rssi.size > 0 and np.isfinite(rssi[i]):
            b_rssi = float(np.median(w_rssi))
            rssi_dev[i] = rssi[i] - b_rssi

    df["causal_inst_z"] = inst_z
    df["causal_inst_ratio"] = inst_ratio
    df["causal_stat_z"] = stat_z
    df["causal_stat_ratio"] = stat_ratio
    df["causal_rssi_dev"] = rssi_dev
    return df


def _safe_mean(arr: np.ndarray, default: float = 0.0) -> float:
    valid = arr[np.isfinite(arr)]
    return float(np.mean(valid)) if valid.size > 0 else default


def _safe_max(arr: np.ndarray, default: float = 0.0) -> float:
    valid = arr[np.isfinite(arr)]
    return float(np.max(valid)) if valid.size > 0 else default


def _safe_std(arr: np.ndarray, default: float = 0.0) -> float:
    valid = arr[np.isfinite(arr)]
    return float(np.std(valid, ddof=0)) if valid.size >= 2 else default


def _safe_span(arr: np.ndarray, default: float = 0.0) -> float:
    valid = arr[np.isfinite(arr)]
    return float(np.max(valid) - np.min(valid)) if valid.size >= 2 else default


def build_features_from_frames(
    *,
    targets_df: pd.DataFrame,
    sensor_df: pd.DataFrame,
    csi_df: pd.DataFrame,
    vision_df: pd.DataFrame,
) -> pd.DataFrame:
    """Pure in-memory strictly causal feature builder (easily unit-testable).

    Parameters
    ----------
    targets_df:
        1-second target buckets with metadata columns (`bucket_ts`, `session_id`,
        `scenario_code`, `expected_room`, `expected_occupied`, `expected_motion`,
        `lighting_condition`, `lighting_regime`, `lr_light_lux`, `link_topology`,
        `cam_online`, `rule_*`).
    sensor_df:
        Raw causal `sensor01` rows (`ts_s` or `sort_ts`, `msg_type`, `event_type`,
        `pir`, `distance_cm_raw`, `light_lux`, `sound_level_raw`).
    csi_df:
        Raw causal `peer_local` CSI rows (`ts_s` or `event_ts`, `csi_frames`,
        `instant_delta`, `static_delta`, `rssi_dbm`, `band_low`, `band_mid`,
        `band_high`, `subcarrier_std`).
    vision_df:
        Raw causal `cam01` vision rows (`ts_s` or `event_ts`, `person_detected`,
        `person_count`, `max_person_conf`).
    """
    if targets_df.empty:
        return pd.DataFrame(columns=list(METADATA_COLUMNS) + list(FEATURE_SETS["full_multimodal"]))

    tdf = targets_df.copy().reset_index(drop=True)
    target_ts = _to_epoch_s(tdf["bucket_ts"])

    # Prepare sensor01 arrays (split telemetry vs events cleanly)
    sdf = sensor_df.copy()
    if not sdf.empty:
        if "ts_s" not in sdf.columns:
            sdf["ts_s"] = _to_epoch_s(sdf["sort_ts"])
        sdf = sdf.sort_values("ts_s", kind="mergesort").reset_index(drop=True)
        tele_df = sdf[sdf["msg_type"] == "telemetry"].reset_index(drop=True)
        ev_df = sdf[sdf["msg_type"] == "event"].reset_index(drop=True)
    else:
        tele_df = pd.DataFrame()
        ev_df = pd.DataFrame()

    s_all_ts = sdf["ts_s"].to_numpy(dtype=np.float64) if not sdf.empty else np.empty(0, dtype=np.float64)
    s_all_pir = (
        sdf["pir"].fillna(False).astype(bool).to_numpy(dtype=np.float64)
        if not sdf.empty
        else np.empty(0, dtype=np.float64)
    )

    t_ts = tele_df["ts_s"].to_numpy(dtype=np.float64) if not tele_df.empty else np.empty(0, dtype=np.float64)
    t_dist = (
        pd.to_numeric(tele_df["distance_cm_raw"], errors="coerce").to_numpy(dtype=np.float64)
        if not tele_df.empty
        else np.empty(0, dtype=np.float64)
    )
    t_lux = (
        pd.to_numeric(tele_df["light_lux"], errors="coerce").to_numpy(dtype=np.float64)
        if not tele_df.empty
        else np.empty(0, dtype=np.float64)
    )
    t_snd = (
        pd.to_numeric(tele_df["sound_level_raw"], errors="coerce").to_numpy(dtype=np.float64)
        if not tele_df.empty
        else np.empty(0, dtype=np.float64)
    )

    e_ts = ev_df["ts_s"].to_numpy(dtype=np.float64) if not ev_df.empty else np.empty(0, dtype=np.float64)
    e_is_pir_edge = (
        ev_df["event_type"].isin(["PIR_MOTION_START", "PIR_MOTION_END"]).to_numpy(dtype=np.float64)
        if not ev_df.empty
        else np.empty(0, dtype=np.float64)
    )

    # Prepare causal CSI series
    cdf = csi_df.copy()
    if not cdf.empty:
        if "ts_s" not in cdf.columns:
            cdf["ts_s"] = _to_epoch_s(cdf["event_ts"])
        cdf = _compute_causal_csi_series(cdf)
        c_ts = cdf["ts_s"].to_numpy(dtype=np.float64)
        c_frames = pd.to_numeric(cdf["csi_frames"], errors="coerce").fillna(0.0).to_numpy(dtype=np.float64)
        c_iz = cdf["causal_inst_z"].to_numpy(dtype=np.float64)
        c_ir = cdf["causal_inst_ratio"].to_numpy(dtype=np.float64)
        c_sz = cdf["causal_stat_z"].to_numpy(dtype=np.float64)
        c_sr = cdf["causal_stat_ratio"].to_numpy(dtype=np.float64)
        c_rssi = pd.to_numeric(cdf["rssi_dbm"], errors="coerce").to_numpy(dtype=np.float64)
        c_rdev = cdf["causal_rssi_dev"].to_numpy(dtype=np.float64)
        c_bl = pd.to_numeric(cdf["band_low"], errors="coerce").to_numpy(dtype=np.float64)
        c_bm = pd.to_numeric(cdf["band_mid"], errors="coerce").to_numpy(dtype=np.float64)
        c_bh = pd.to_numeric(cdf["band_high"], errors="coerce").to_numpy(dtype=np.float64)
        c_sc = pd.to_numeric(cdf["subcarrier_std"], errors="coerce").to_numpy(dtype=np.float64)
    else:
        c_ts = np.empty(0, dtype=np.float64)
        c_frames = c_iz = c_ir = c_sz = c_sr = c_rssi = c_rdev = c_bl = c_bm = c_bh = c_sc = np.empty(0, dtype=np.float64)

    # Prepare vision arrays
    vdf = vision_df.copy()
    if not vdf.empty:
        if "ts_s" not in vdf.columns:
            vdf["ts_s"] = _to_epoch_s(vdf["event_ts"])
        vdf = vdf.sort_values("ts_s", kind="mergesort").reset_index(drop=True)
        v_ts = vdf["ts_s"].to_numpy(dtype=np.float64)
        v_person = vdf["person_detected"].fillna(False).astype(bool).to_numpy(dtype=np.float64)
        v_cnt = pd.to_numeric(vdf["person_count"], errors="coerce").fillna(0.0).to_numpy(dtype=np.float64)
        v_conf = pd.to_numeric(vdf["max_person_conf"], errors="coerce").fillna(0.0).to_numpy(dtype=np.float64)
    else:
        v_ts = np.empty(0, dtype=np.float64)
        v_person = v_cnt = v_conf = np.empty(0, dtype=np.float64)

    def _window_slice(ts_arr: np.ndarray, t_end: float, width_s: float) -> slice:
        """Strictly causal slice for timestamps in (t_end - width_s, t_end]."""
        hi = int(np.searchsorted(ts_arr, t_end, side="right"))
        lo = int(np.searchsorted(ts_arr, t_end - width_s, side="right"))
        return slice(lo, hi)

    rows_out: list[dict[str, Any]] = []
    for idx in range(len(tdf)):
        # Target second bucket `t`: covers [bucket_ts, bucket_ts + 0.999999s] — strictly <= bucket_ts + 1.0 - eps
        # Wait: gold.fused_home_timeline assigns event_ts truncated down to bucket_ts (`date_trunc('second', ...)`),
        # so packets inside second `bucket_ts` have timestamp in [bucket_ts, bucket_ts + 1.0).
        # Using `t_end = bucket_ts + 0.999999` includes all packets of the current second while NEVER peeking
        # into `bucket_ts + 1.0` or any future second!
        t_end = float(target_ts[idx]) + 0.999999

        # --- Causal sensor01 wall & sound trailing 150 s baselines ---
        sl_base = _window_slice(t_ts, t_end, BASELINE_LOOKBACK_S)
        base_dists = t_dist[sl_base]
        base_dists = base_dists[np.isfinite(base_dists)]
        wall_base = float(np.quantile(base_dists, 0.85)) if base_dists.size >= 10 else WALL_BASELINE_FALLBACK_CM
        near_thresh = wall_base - NEAR_ZONE_MARGIN_CM

        base_snds = t_snd[sl_base]
        base_snds = base_snds[np.isfinite(base_snds)]
        snd_base = float(np.median(base_snds)) if base_snds.size > 0 else 6.0

        # --- Living Room PIR (1 s, 3 s, 5 s) ---
        sl_p1 = _window_slice(s_all_ts, t_end, 1.0)
        sl_p3 = _window_slice(s_all_ts, t_end, 3.0)
        sl_p5 = _window_slice(s_all_ts, t_end, 5.0)
        sl_e5 = _window_slice(e_ts, t_end, 5.0)

        lr_pir_1s = _safe_max(s_all_pir[sl_p1], 0.0)
        lr_pir_duty_3s = _safe_mean(s_all_pir[sl_p3], 0.0)
        lr_pir_duty_5s = _safe_mean(s_all_pir[sl_p5], 0.0)
        lr_pir_edges_5s = float(np.sum(e_is_pir_edge[sl_e5])) if sl_e5.stop > sl_e5.start else 0.0

        # --- Living Room Ultrasonic (3 s, 5 s — explicit missingness) ---
        sl_t3 = _window_slice(t_ts, t_end, 3.0)
        sl_t5 = _window_slice(t_ts, t_end, 5.0)

        d3 = t_dist[sl_t3]
        d5 = t_dist[sl_t5]
        n_t3 = d3.size
        n_t5 = d5.size
        v3 = d3[np.isfinite(d3)]
        v5 = d5[np.isfinite(d5)]

        lr_us_valid_rate_3s = float(v3.size / n_t3) if n_t3 > 0 else 0.0
        lr_us_valid_rate_5s = float(v5.size / n_t5) if n_t5 > 0 else 0.0
        lr_us_near_rate_3s = float(np.sum(v3 < near_thresh) / n_t3) if n_t3 > 0 else 0.0
        lr_us_near_rate_5s = float(np.sum(v5 < near_thresh) / n_t5) if n_t5 > 0 else 0.0
        if v5.size > 0 and wall_base > 0:
            closeness = float(np.clip((wall_base - float(np.min(v5))) / wall_base, 0.0, 1.0))
        else:
            closeness = 0.0
        lr_us_dist_std_5s = _safe_std(v5, 0.0)

        # --- Living Room Acoustic & Relative Lux Change (3 s, 5 s) ---
        s3 = t_snd[sl_t3]
        s5 = t_snd[sl_t5]
        lr_sound_excess_max_3s = max(0.0, _safe_max(s3, snd_base) - snd_base)
        lr_sound_excess_max_5s = max(0.0, _safe_max(s5, snd_base) - snd_base)
        lr_sound_std_5s = _safe_std(s5, 0.0)

        l3 = t_lux[sl_t3]
        l3_v = l3[np.isfinite(l3)]
        l5 = t_lux[sl_t5]
        l5_v = l5[np.isfinite(l5)]
        lr_lux_rel_change_3s = (
            float((np.max(l3_v) - np.min(l3_v)) / max(float(np.median(l3_v)), 1.0)) if l3_v.size >= 2 else 0.0
        )
        lr_lux_rel_change_5s = (
            float((np.max(l5_v) - np.min(l5_v)) / max(float(np.median(l5_v)), 1.0)) if l5_v.size >= 2 else 0.0
        )

        # --- Bedroom/Bathroom peer_local 4 Hz CSI (1 s, 3 s, 5 s) ---
        sl_c1 = _window_slice(c_ts, t_end, 1.0)
        sl_c3 = _window_slice(c_ts, t_end, 3.0)
        sl_c5 = _window_slice(c_ts, t_end, 5.0)

        csi_frames_rate_3s = float(np.sum(c_frames[sl_c3]) / 3.0) if sl_c3.stop > sl_c3.start else 0.0
        csi_instant_z_mean_1s = _safe_mean(c_iz[sl_c1], 0.0)
        csi_instant_z_max_3s = _safe_max(c_iz[sl_c3], 0.0)
        csi_instant_z_mean_5s = _safe_mean(c_iz[sl_c5], 0.0)
        csi_instant_z_max_5s = _safe_max(c_iz[sl_c5], 0.0)
        csi_instant_z_std_5s = _safe_std(c_iz[sl_c5], 0.0)
        csi_instant_ratio_max_5s = _safe_max(c_ir[sl_c5], 1.0)

        csi_static_z_mean_1s = _safe_mean(c_sz[sl_c1], 0.0)
        csi_static_z_mean_3s = _safe_mean(c_sz[sl_c3], 0.0)
        csi_static_z_mean_5s = _safe_mean(c_sz[sl_c5], 0.0)
        csi_static_z_max_5s = _safe_max(c_sz[sl_c5], 0.0)
        csi_static_ratio_mean_5s = _safe_mean(c_sr[sl_c5], 1.0)

        rdev5 = c_rdev[sl_c5]
        csi_rssi_abs_dev_max_5s = _safe_max(np.abs(rdev5), 0.0)
        csi_rssi_span_3s = _safe_span(c_rssi[sl_c3], 0.0)
        csi_rssi_span_5s = _safe_span(c_rssi[sl_c5], 0.0)

        band_stds = [
            _safe_std(c_bl[sl_c5], 0.0),
            _safe_std(c_bm[sl_c5], 0.0),
            _safe_std(c_bh[sl_c5], 0.0),
        ]
        csi_band_motion_std_5s = float(np.mean(band_stds))
        csi_sc_std_change_5s = _safe_std(c_sc[sl_c5], 0.0)

        # --- Living Room Vision cam01 (causal 5 s hold, isolated in VISION_FEATURES) ---
        sl_v5 = _window_slice(v_ts, t_end, 5.0)
        vp5 = v_person[sl_v5]
        cam_person_5s = _safe_max(vp5, 0.0)
        cam_max_conf_5s = _safe_max(v_conf[sl_v5], 0.0) if cam_person_5s > 0.0 else 0.0
        cam_person_count_5s = _safe_max(v_cnt[sl_v5], 0.0) if cam_person_5s > 0.0 else 0.0
        cam_checked_no_person_5s = 1.0 if (vp5.size > 0 and cam_person_5s == 0.0) else 0.0
        cam_online = float(bool(tdf.at[idx, "cam_online"])) if "cam_online" in tdf.columns else 0.0

        row: dict[str, Any] = {
            "bucket_ts": tdf.at[idx, "bucket_ts"],
            "session_id": str(tdf.at[idx, "session_id"]),
            "scenario_code": str(tdf.at[idx, "scenario_code"]),
            "expected_room": str(tdf.at[idx, "expected_room"]),
            "expected_occupied": bool(tdf.at[idx, "expected_occupied"]),
            "expected_motion": bool(tdf.at[idx, "expected_motion"]),
            "lighting_condition": str(tdf.at[idx, "lighting_condition"]),
            "lighting_regime": str(tdf.at[idx, "lighting_regime"]),
            "lr_light_lux": tdf.at[idx, "lr_light_lux"],
            "link_topology": str(tdf.at[idx, "link_topology"]),
            "rule_dominant_room": str(tdf.at[idx, "rule_dominant_room"]),
            "rule_fusion_state": str(tdf.at[idx, "rule_fusion_state"]),
            "rule_decision_rule": str(tdf.at[idx, "rule_decision_rule"]),
            "rule_pred_occupied": bool(tdf.at[idx, "rule_pred_occupied"]),
            "rule_pred_room": str(tdf.at[idx, "rule_pred_room"]),
            # sensor01 features
            "lr_pir_1s": lr_pir_1s,
            "lr_pir_duty_3s": lr_pir_duty_3s,
            "lr_pir_duty_5s": lr_pir_duty_5s,
            "lr_pir_edges_5s": lr_pir_edges_5s,
            "lr_us_valid_rate_3s": lr_us_valid_rate_3s,
            "lr_us_valid_rate_5s": lr_us_valid_rate_5s,
            "lr_us_near_rate_3s": lr_us_near_rate_3s,
            "lr_us_near_rate_5s": lr_us_near_rate_5s,
            "lr_us_closeness_max_5s": closeness,
            "lr_us_dist_std_5s": lr_us_dist_std_5s,
            "lr_sound_excess_max_3s": lr_sound_excess_max_3s,
            "lr_sound_excess_max_5s": lr_sound_excess_max_5s,
            "lr_sound_std_5s": lr_sound_std_5s,
            "lr_lux_rel_change_3s": lr_lux_rel_change_3s,
            "lr_lux_rel_change_5s": lr_lux_rel_change_5s,
            # peer_local CSI features
            "csi_frames_rate_3s": csi_frames_rate_3s,
            "csi_instant_z_mean_1s": csi_instant_z_mean_1s,
            "csi_instant_z_max_3s": csi_instant_z_max_3s,
            "csi_instant_z_mean_5s": csi_instant_z_mean_5s,
            "csi_instant_z_max_5s": csi_instant_z_max_5s,
            "csi_instant_z_std_5s": csi_instant_z_std_5s,
            "csi_instant_ratio_max_5s": csi_instant_ratio_max_5s,
            "csi_static_z_mean_1s": csi_static_z_mean_1s,
            "csi_static_z_mean_3s": csi_static_z_mean_3s,
            "csi_static_z_mean_5s": csi_static_z_mean_5s,
            "csi_static_z_max_5s": csi_static_z_max_5s,
            "csi_static_ratio_mean_5s": csi_static_ratio_mean_5s,
            "csi_rssi_abs_dev_max_5s": csi_rssi_abs_dev_max_5s,
            "csi_rssi_span_3s": csi_rssi_span_3s,
            "csi_rssi_span_5s": csi_rssi_span_5s,
            "csi_band_motion_std_5s": csi_band_motion_std_5s,
            "csi_sc_std_change_5s": csi_sc_std_change_5s,
            # vision features
            "cam_person_5s": cam_person_5s,
            "cam_max_conf_5s": cam_max_conf_5s,
            "cam_person_count_5s": cam_person_count_5s,
            "cam_checked_no_person_5s": cam_checked_no_person_5s,
            "cam_online": cam_online,
        }
        rows_out.append(row)

    return pd.DataFrame(rows_out)


def load_labeled_feature_dataset(
    db_path: pathlib.Path = DEFAULT_DB_PATH,
    *,
    topology: str | None = "peer_local",
) -> pd.DataFrame:
    """Load labeled ground-truth seconds from DuckDB and compute strictly causal features."""
    con = connect_with_retry(db_path, read_only=True)
    try:
        topo_clause = "WHERE gt.link_topology = ?" if topology else ""
        params = [topology] if topology else []
        targets_df = con.execute(
            f"""
            SELECT
                f.bucket_ts,
                gt.session_id,
                gt.scenario_code,
                gt.expected_room,
                gt.expected_occupied,
                gt.expected_motion,
                gt.lighting_condition,
                f.lighting_regime,
                f.lr_light_lux,
                gt.link_topology,
                f.cam_online,
                f.dominant_room AS rule_dominant_room,
                f.fusion_state AS rule_fusion_state,
                f.decision_rule AS rule_decision_rule,
                (f.dominant_room NOT IN ('none', 'unknown', 'ambiguous')
                 AND f.fusion_state != 'AMBIENT_CANDIDATE') AS rule_pred_occupied,
                CASE
                    WHEN f.dominant_room NOT IN ('none', 'unknown', 'ambiguous')
                     AND f.fusion_state != 'AMBIENT_CANDIDATE'
                        THEN f.dominant_room
                    ELSE 'none'
                END AS rule_pred_room
            FROM gold.fused_home_timeline f
            JOIN bronze.ground_truth_labels gt
              ON f.bucket_ts >= gt.start_ts
             AND f.bucket_ts <= gt.end_ts
            {topo_clause}
            QUALIFY ROW_NUMBER() OVER (PARTITION BY f.bucket_ts ORDER BY gt.labeled_at DESC, gt.label_id DESC) = 1
            ORDER BY f.bucket_ts ASC
            """,
            params,
        ).df()

        if targets_df.empty:
            return build_features_from_frames(
                targets_df=targets_df,
                sensor_df=pd.DataFrame(),
                csi_df=pd.DataFrame(),
                vision_df=pd.DataFrame(),
            )

        # Filter Silver queries strictly to per-session windows [session_min - 180 s, session_max + 2 s]
        # so extraction stays instantaneous even when the DB spans weeks of unlabeled history.
        session_spans = (
            targets_df.assign(_ts=pd.to_datetime(targets_df["bucket_ts"], utc=True))
            .groupby("session_id")["_ts"]
            .agg(["min", "max"])
            .reset_index()
        )
        span_clauses_sensor = []
        span_clauses_event = []
        span_params: list[str] = []
        for _, sp in session_spans.iterrows():
            lo = (sp["min"] - pd.Timedelta(seconds=BASELINE_LOOKBACK_S + 30)).isoformat()
            hi = (sp["max"] + pd.Timedelta(seconds=2)).isoformat()
            span_clauses_sensor.append("(sort_ts >= CAST(? AS TIMESTAMPTZ) AND sort_ts <= CAST(? AS TIMESTAMPTZ))")
            span_clauses_event.append("(event_ts >= CAST(? AS TIMESTAMPTZ) AND event_ts <= CAST(? AS TIMESTAMPTZ))")
            span_params.extend([lo, hi])
        sensor_span_sql = " OR ".join(span_clauses_sensor)
        event_span_sql = " OR ".join(span_clauses_event)

        sensor_df = con.execute(
            f"""
            SELECT
                sort_ts,
                msg_type,
                event_type,
                pir,
                distance_cm_raw,
                light_lux,
                sound_level_raw
            FROM silver.sensor_readings
            WHERE location = 'livingroom'
              AND device_id = 'sensor01'
              AND NOT is_warmup
              AND ({sensor_span_sql})
            ORDER BY sort_ts ASC
            """,
            span_params,
        ).df()

        csi_topo_clause = "AND link_topology = ?" if topology else ""
        csi_params = list(span_params) + ([topology] if topology else [])
        csi_df = con.execute(
            f"""
            SELECT
                event_ts,
                csi_frames,
                instant_delta,
                static_delta,
                rssi_dbm,
                band_low,
                band_mid,
                band_high,
                subcarrier_std
            FROM silver.csi_readings
            WHERE location = 'bedroom'
              AND device_id = 'csi01'
              AND csi_frames > 0
              AND baseline_ready
              AND ({event_span_sql})
              {csi_topo_clause}
            ORDER BY event_ts ASC
            """,
            csi_params,
        ).df()

        vision_df = con.execute(
            f"""
            SELECT
                event_ts,
                person_detected,
                person_count,
                max_person_conf
            FROM silver.vision_detections
            WHERE location = 'livingroom'
              AND device_id = 'cam01'
              AND ({event_span_sql})
            ORDER BY event_ts ASC
            """,
            span_params,
        ).df()
    finally:
        con.close()

    return build_features_from_frames(
        targets_df=targets_df,
        sensor_df=sensor_df,
        csi_df=csi_df,
        vision_df=vision_df,
    )


if __name__ == "__main__":
    df = load_labeled_feature_dataset()
    print(f"Loaded {len(df)} causal feature rows across {df['session_id'].nunique()} sessions.")
    print("Sessions:", df.groupby("session_id")["scenario_code"].count().to_dict())
    print("Feature count (full):", len(select_feature_columns("full_multimodal")))
    print("Feature count (camera_free):", len(select_feature_columns("camera_free")))
