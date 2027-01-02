"""Unit tests for Phase 7 Local Multimodal ML Feature Extraction & Leak-Free LOSO Pipeline."""

from __future__ import annotations

import ast
import datetime
import pathlib
import sys
import tempfile
import unittest

import numpy as np
import pandas as pd

REPO_ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from data_pipeline.build_medallion import connect_with_retry
from ml.features import (
    FEATURE_SETS,
    VISION_FEATURES,
    build_features_from_frames,
    select_feature_columns,
)
from ml.train_eval import (
    canonicalize_room,
    compute_eval_metrics,
    run_loso_benchmark,
    verify_leak_free_splits,
    write_results_to_duckdb,
)


def _make_synthetic_session_frames(
    session_id: str,
    t0: datetime.datetime,
    *,
    lux: float = 120.0,
    csi_base_rssi: float = -50.0,
    cam_works: bool = True,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Generate one synthetic 3-scenario session with 30 s inter-scenario gaps.

    Scenarios (10 s each, separated by 30 s quiet gaps so 5 s causal windows never bleed):
      - [0..9]   EMPTY_QUIET         (room='none', occ=False)
      - [40..49] LIVING_MOVING       (room='livingroom', occ=True)
      - [80..89] BED_BATH_CORRIDOR   (room='bedroom_or_bathroom', occ=True)
    """
    rng = np.random.default_rng(abs(hash(session_id)) % (2**31))
    targets = []
    sensor_rows = []
    csi_rows = []
    vision_rows = []

    # Generate 40 s pre-roll quiet baseline + 95 s session
    for s in range(-40, 95):
        ts = t0 + datetime.timedelta(seconds=s)
        in_living = 40 <= s <= 49
        in_corridor = 80 <= s <= 89
        in_empty = 0 <= s <= 9

        pir = bool(in_living)
        dist = float(80.0 + rng.normal(0, 2.0)) if in_living else np.nan
        snd = int(18 if in_living else 6)
        sensor_rows.append(
            {
                "sort_ts": ts,
                "msg_type": "telemetry",
                "event_type": None,
                "pir": pir,
                "distance_cm_raw": dist,
                "light_lux": lux + (2.0 if in_living else 0.0),
                "sound_level_raw": snd,
            }
        )
        if in_living and s == 40:
            sensor_rows.append(
                {
                    "sort_ts": ts + datetime.timedelta(milliseconds=150),
                    "msg_type": "event",
                    "event_type": "PIR_MOTION_START",
                    "pir": True,
                    "distance_cm_raw": dist,
                    "light_lux": lux,
                    "sound_level_raw": snd,
                }
            )

        # 4 Hz peer_local CSI (elevated sub-threshold static/instant signal in corridor)
        for sub in range(4):
            ts_c = ts + datetime.timedelta(milliseconds=sub * 250)
            csi_rows.append(
                {
                    "event_ts": ts_c,
                    "csi_frames": 6,
                    "instant_delta": float((0.085 if in_corridor else 0.032) + rng.normal(0, 0.004)),
                    "static_delta": float((0.070 if in_corridor else 0.024) + rng.normal(0, 0.003)),
                    "rssi_dbm": float(csi_base_rssi + (rng.uniform(-2.2, 0.4) if in_corridor else rng.uniform(-0.1, 0.1))),
                    "band_low": float(1.0 + (rng.normal(0, 0.08) if in_corridor else rng.normal(0, 0.01))),
                    "band_mid": float(1.0 + (rng.normal(0, 0.08) if in_corridor else rng.normal(0, 0.01))),
                    "band_high": float(1.0 + (rng.normal(0, 0.08) if in_corridor else rng.normal(0, 0.01))),
                    "subcarrier_std": float(0.25 + (rng.normal(0, 0.03) if in_corridor else rng.normal(0, 0.003))),
                }
            )

        if in_living and s in (40, 45):
            vision_rows.append(
                {
                    "event_ts": ts + datetime.timedelta(milliseconds=300),
                    "person_detected": bool(cam_works),
                    "person_count": 1 if cam_works else 0,
                    "max_person_conf": 0.89 if cam_works else np.nan,
                }
            )

        if in_empty or in_living or in_corridor:
            sc = "EMPTY_QUIET" if in_empty else ("LIVING_MOVING" if in_living else "BED_BATH_CORRIDOR")
            room = "none" if in_empty else ("livingroom" if in_living else "bedroom_or_bathroom")
            occ = not in_empty
            # Deliberately simulate Phase 6 hard rule missing sub-threshold corridor CSI
            rule_room = "livingroom" if in_living else "none"
            targets.append(
                {
                    "bucket_ts": ts,
                    "session_id": session_id,
                    "scenario_code": sc,
                    "expected_room": room,
                    "expected_occupied": occ,
                    "expected_motion": occ,
                    "lighting_condition": "dark" if lux < 5.0 else "bright",
                    "lighting_regime": "PITCH_DARK" if lux < 5.0 else "LIT",
                    "lr_light_lux": lux,
                    "link_topology": "peer_local",
                    "cam_online": True,
                    "rule_dominant_room": rule_room,
                    "rule_fusion_state": "OCCUPIED_MOTION" if in_living else "QUIET",
                    "rule_decision_rule": "R4_LR_PIR_PRIORITY" if in_living else "R10_ALL_ONLINE_QUIET",
                    "rule_pred_occupied": in_living,
                    "rule_pred_room": rule_room,
                }
            )

    return pd.DataFrame(targets), pd.DataFrame(sensor_rows), pd.DataFrame(csi_rows), pd.DataFrame(vision_rows)


class TestPhase7MlPipeline(unittest.TestCase):
    def test_camera_free_feature_mask_has_zero_vision_columns(self) -> None:
        cf_cols = select_feature_columns("camera_free")
        full_cols = select_feature_columns("full_multimodal")
        self.assertGreater(len(cf_cols), 20)
        self.assertTrue(all(not c.startswith("cam_") for c in cf_cols))
        self.assertTrue(set(VISION_FEATURES).isdisjoint(set(cf_cols)))
        self.assertEqual(set(full_cols) - set(cf_cols), set(VISION_FEATURES))
        self.assertEqual(set(FEATURE_SETS.keys()), {"full_multimodal", "camera_free", "sensor01_only", "csi_only", "vision_only"})

    def test_strict_causality_no_future_leakage(self) -> None:
        """Mutating all sensor/CSI/vision packets after t_cut must NOT change features at <= t_cut."""
        t0 = datetime.datetime(2027, 1, 1, 10, 0, 0, tzinfo=datetime.timezone.utc)
        t_df, s_df, c_df, v_df = _make_synthetic_session_frames("sess_causal", t0)
        base_feats = build_features_from_frames(targets_df=t_df, sensor_df=s_df, csi_df=c_df, vision_df=v_df)

        # Pick cut time at the end of LIVING_MOVING (s=49 -> t_cut + 0.999999s; everything at s >= 50 is future)
        t_cut = t0 + datetime.timedelta(seconds=50)
        s_mut = s_df.copy()
        s_mut.loc[s_mut["sort_ts"] >= t_cut, "pir"] = True
        s_mut.loc[s_mut["sort_ts"] >= t_cut, "distance_cm_raw"] = 15.0
        s_mut.loc[s_mut["sort_ts"] >= t_cut, "sound_level_raw"] = 999
        s_mut.loc[s_mut["sort_ts"] >= t_cut, "light_lux"] = 5000.0

        c_mut = c_df.copy()
        c_mut.loc[c_mut["event_ts"] >= t_cut, "instant_delta"] = 9.9
        c_mut.loc[c_mut["event_ts"] >= t_cut, "static_delta"] = 9.9
        c_mut.loc[c_mut["event_ts"] >= t_cut, "rssi_dbm"] = -99.0

        v_mut = pd.concat(
            [
                v_df,
                pd.DataFrame(
                    [
                        {
                            "event_ts": t_cut + datetime.timedelta(milliseconds=10),
                            "person_detected": True,
                            "person_count": 5,
                            "max_person_conf": 0.99,
                        }
                    ]
                ),
            ],
            ignore_index=True,
        )

        mut_feats = build_features_from_frames(targets_df=t_df, sensor_df=s_mut, csi_df=c_mut, vision_df=v_mut)
        mask_past = pd.to_datetime(base_feats["bucket_ts"], utc=True) < pd.Timestamp(t_cut)
        feat_cols = select_feature_columns("full_multimodal")

        pd.testing.assert_frame_equal(
            base_feats.loc[mask_past, feat_cols].reset_index(drop=True),
            mut_feats.loc[mask_past, feat_cols].reset_index(drop=True),
            check_exact=False,
            atol=1e-12,
        )

    def test_leakage_guard_rejects_shared_session_and_adjacent_timestamps(self) -> None:
        t0 = datetime.datetime(2027, 1, 1, 10, 0, 0, tzinfo=datetime.timezone.utc)
        df = pd.DataFrame(
            {
                "bucket_ts": [t0 + datetime.timedelta(seconds=i) for i in range(6)],
                "session_id": ["s1", "s1", "s1", "s2", "s2", "s2"],
            }
        )
        # Case 1: Shared session across train & test -> must raise
        bad_session_splits = [(np.array([0, 1, 3, 4]), np.array([2, 5]))]
        with self.assertRaises(AssertionError):
            verify_leak_free_splits(df, bad_session_splits)

        # Case 2: Different session IDs but only 1 s apart -> must raise temporal boundary error
        adjacent_splits = [
            (np.array([0, 1, 2]), np.array([3, 4, 5])),
            (np.array([3, 4, 5]), np.array([0, 1, 2])),
        ]
        with self.assertRaises(AssertionError):
            verify_leak_free_splits(df, adjacent_splits, min_gap_s=5.0)

        # Case 3: Well-separated sessions (1 hour apart) -> must pass cleanly
        df_clean = pd.DataFrame(
            {
                "bucket_ts": [t0 + datetime.timedelta(seconds=i) for i in range(3)]
                + [t0 + datetime.timedelta(hours=1, seconds=i) for i in range(3)],
                "session_id": ["s1", "s1", "s1", "s2", "s2", "s2"],
            }
        )
        verify_leak_free_splits(df_clean, adjacent_splits, min_gap_s=5.0)

    def test_end_to_end_loso_camera_free_beats_rule_on_subthreshold_csi(self) -> None:
        """On 3 synthetic cross-day sessions, camera-free ML must recover sub-threshold corridor CSI."""
        t1 = datetime.datetime(2027, 1, 1, 10, 0, 0, tzinfo=datetime.timezone.utc)
        t2 = datetime.datetime(2027, 1, 2, 10, 0, 0, tzinfo=datetime.timezone.utc)
        t3 = datetime.datetime(2027, 1, 3, 21, 0, 0, tzinfo=datetime.timezone.utc)

        parts = []
        for sid, ts0, lux, rssi, cam_ok in [
            ("sess_day1_lit", t1, 150.0, -52.0, True),
            ("sess_day2_lit", t2, 300.0, -43.0, True),
            ("sess_day3_dark", t3, 2.0, -48.0, False),
        ]:
            t_df, s_df, c_df, v_df = _make_synthetic_session_frames(
                sid, ts0, lux=lux, csi_base_rssi=rssi, cam_works=cam_ok
            )
            parts.append(build_features_from_frames(targets_df=t_df, sensor_df=s_df, csi_df=c_df, vision_df=v_df))

        full_df = pd.concat(parts, ignore_index=True)
        res = run_loso_benchmark(full_df, perm_repeats=2)

        r3 = res.summary_df[res.summary_df["task"] == "room_3class"]
        rule_row = r3[r3["model_name"] == "phase6_rules"].iloc[0]
        cf_rows = r3[r3["feature_set"] == "camera_free"]
        best_cf_row = cf_rows.sort_values("room_macro_f1_pct", ascending=False).iloc[0]

        # Rule baseline missed all corridor seconds (RoomAcc = 50%), camera-free ML must clearly beat it
        self.assertAlmostEqual(float(rule_row["room_accuracy_pct"]), 50.0, places=1)
        self.assertGreater(float(best_cf_row["room_accuracy_pct"]), 85.0)
        self.assertGreater(float(best_cf_row["f1_pct"]), float(rule_row["f1_pct"]))
        self.assertFalse(bool(best_cf_row["camera_used"]))
        self.assertGreater(len(res.importance_df), 0)
        self.assertEqual(canonicalize_room("bedroom"), "bedroom_or_bathroom")
        self.assertEqual(canonicalize_room("bathroom"), "bedroom_or_bathroom")

        # Verify DuckDB Gold persistence for all 7 Phase 7 tables & Streamlit Tab 8 hooks
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = pathlib.Path(tmpdir) / "phase7_test.duckdb"
            write_results_to_duckdb(res, db_path)
            con = connect_with_retry(db_path, read_only=True)
            try:
                expected_tables = [
                    "gold.ml_eval_summary",
                    "gold.ml_eval_by_session",
                    "gold.ml_eval_by_scenario",
                    "gold.ml_eval_by_lighting",
                    "gold.ml_confusion_matrix",
                    "gold.ml_feature_importance",
                    "gold.ml_failure_cases",
                ]
                for tbl in expected_tables:
                    cnt = int(con.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0])
                    if tbl != "gold.ml_failure_cases":
                        self.assertGreater(cnt, 0, f"{tbl} should be non-empty")
            finally:
                con.close()

    def test_streamlit_tab8_syntax_and_gold_hooks(self) -> None:
        dash_path = REPO_ROOT / "dashboard" / "phase3_streamlit.py"
        src = dash_path.read_text(encoding="utf-8")
        ast.parse(src, filename=str(dash_path))
        self.assertIn("8. Phase 7 ML & Camera-Free", src)
        self.assertIn("PEER-LOCAL LINK (csi02 TX → csi01 RX)", src)
        self.assertIn("csi02 (PEER TX)", src)
        for tbl in (
            "gold.ml_eval_summary",
            "gold.ml_eval_by_session",
            "gold.ml_eval_by_scenario",
            "gold.ml_eval_by_lighting",
            "gold.ml_confusion_matrix",
            "gold.ml_feature_importance",
            "gold.ml_failure_cases",
        ):
            self.assertIn(tbl, src)

    def test_compute_eval_metrics_matches_exact_counts(self) -> None:
        m = compute_eval_metrics(
            y_occ_true=np.array([False, True, True, True]),
            y_occ_pred=np.array([False, True, True, False]),
            y_room_true=np.array(["none", "livingroom", "bedroom_or_bathroom", "livingroom"]),
            y_room_pred=np.array(["none", "livingroom", "bedroom", "none"]),
        )
        self.assertEqual((m["tp"], m["fp"], m["fn"], m["tn"]), (2, 0, 1, 1))
        self.assertEqual(m["precision_pct"], 100.0)
        self.assertEqual(m["recall_pct"], 66.7)
        self.assertEqual(m["f1_pct"], 80.0)
        self.assertEqual(m["room_accuracy_pct"], 66.7)


if __name__ == "__main__":
    unittest.main()
