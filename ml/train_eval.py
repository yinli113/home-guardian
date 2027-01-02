#!/usr/bin/env python3
"""TillYes Home Guardian — Phase 7 Leak-Free Local ML Benchmark & Camera-Free Ablation.

Evaluates interpretable local ML models strictly via Leave-One-Session-Out
(`LeaveOneGroupOut` grouped on `session_id`) against Phase 6's deterministic
`fused_rule_baseline` on the exact same labeled seconds:

- Zero temporal leakage: train and test folds never share a recording session
  and all preprocessing (imputation, scaling) fits strictly inside each training
  fold via `sklearn.pipeline.Pipeline`.
- Zero fabricated metrics: reports honest out-of-fold Precision, Recall, F1,
  False-Alarm Rate, Room Accuracy, Room Macro-F1, confusion matrices, held-out
  permutation feature importance, and concrete failure cases.
- Camera-free ablation: compares `full_multimodal` vs. `camera_free`
  (`sensor01` + `peer_local` CSI — strictly zero `cam_*` features) vs. single
  modalities overall, per session, per scenario, and by lighting regime.

Usage:
  # Run full 3-fold LOSO benchmark and print honest tables:
  .venv/bin/python ml/train_eval.py

  # Also persist Phase 7 Gold evaluation tables into database/home_guardian.duckdb:
  .venv/bin/python ml/train_eval.py --write-duckdb
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime
import inspect
import pathlib
import sys
from typing import Any

import numpy as np
import pandas as pd
from sklearn.base import BaseEstimator, ClassifierMixin
from sklearn.ensemble import HistGradientBoostingClassifier, RandomForestClassifier
from sklearn.impute import SimpleImputer
from sklearn.inspection import permutation_importance
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import f1_score
from sklearn.model_selection import LeaveOneGroupOut
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

REPO_ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from data_pipeline.build_medallion import DEFAULT_DB_PATH, connect_with_retry  # noqa: E402
from ml.features import (  # noqa: E402
    CSI_FEATURES,
    FEATURE_SETS,
    SENSOR01_FEATURES,
    VISION_FEATURES,
    load_labeled_feature_dataset,
    select_feature_columns,
)

ROOM_CLASSES: tuple[str, ...] = ("none", "livingroom", "bedroom_or_bathroom")
MODEL_NAMES: tuple[str, ...] = ("logreg_l2", "rf_shallow", "hgb_reg")
FACTORED_MODEL_NAMES: tuple[str, ...] = ("factored_logreg", "factored_rf")
ABLATION_FEATURE_SETS: tuple[str, ...] = (
    "full_multimodal",
    "camera_free",
    "sensor01_only",
    "csi_only",
    "vision_only",
)


def make_model_pipeline(
    model_name: str,
    *,
    random_state: int = 42,
    class_weight: str | None = "balanced",
) -> Pipeline:
    """Build an unfitted, regularized local sklearn Pipeline (strictly fit per train fold)."""
    if model_name in ("logreg_l2", "factored_logreg"):
        lr_params = inspect.signature(LogisticRegression).parameters
        reg_kwargs = {"alpha": 2.0} if "alpha" in lr_params else {"C": 0.5}
        return Pipeline(
            [
                ("imputer", SimpleImputer(strategy="median")),
                ("scaler", StandardScaler()),
                (
                    "clf",
                    LogisticRegression(
                        **reg_kwargs,
                        class_weight=class_weight,
                        max_iter=1000,
                        random_state=random_state,
                    ),
                ),
            ]
        )
    if model_name in ("rf_shallow", "factored_rf"):
        return Pipeline(
            [
                ("imputer", SimpleImputer(strategy="median")),
                (
                    "clf",
                    RandomForestClassifier(
                        n_estimators=100,
                        max_depth=4,
                        min_samples_leaf=4,
                        class_weight=class_weight,
                        random_state=random_state,
                        n_jobs=1,
                    ),
                ),
            ]
        )
    if model_name == "hgb_reg":
        return Pipeline(
            [
                ("imputer", SimpleImputer(strategy="median")),
                (
                    "clf",
                    HistGradientBoostingClassifier(
                        max_depth=3,
                        min_samples_leaf=8,
                        l2_regularization=1.0,
                        learning_rate=0.05,
                        max_iter=80,
                        class_weight=class_weight,
                        random_state=random_state,
                    ),
                ),
            ]
        )
    raise ValueError(f"Unknown model_name '{model_name}'. Valid: {', '.join(MODEL_NAMES + FACTORED_MODEL_NAMES)}")


class RoomFactoredClassifier(ClassifierMixin, BaseEstimator):
    """Physics-constrained local multimodal classifier (zero cross-room feature leakage).

    Fits two independent calibrated binary room detectors strictly on each room's
    own physical sensors:
      - Living Room model -> `sensor01` (+ `cam01` only in `full_multimodal`)
      - Bed/Bath Corridor model -> `peer_local` CSI only

    Combines calibrated room posteriors with fixed threshold 0.5 (no test-fold tuning):
      - If max(p_lr, p_corridor) < 0.5 -> 'none'
      - Else -> argmax('livingroom', 'bedroom_or_bathroom')
    """

    def __init__(
        self,
        base_model_name: str = "factored_logreg",
        lr_idx: list[int] | None = None,
        csi_idx: list[int] | None = None,
        random_state: int = 42,
    ) -> None:
        self.base_model_name = base_model_name
        self.lr_idx = lr_idx or []
        self.csi_idx = csi_idx or []
        self.random_state = random_state

    def fit(self, X: np.ndarray, y_room: np.ndarray) -> "RoomFactoredClassifier":
        self.classes_ = np.asarray(ROOM_CLASSES, dtype=object)
        self.lr_pipe_ = make_model_pipeline(self.base_model_name, random_state=self.random_state, class_weight=None)
        self.csi_pipe_ = make_model_pipeline(
            self.base_model_name, random_state=self.random_state + 100, class_weight=None
        )
        y_lr = (y_room == "livingroom").astype(int)
        y_csi = (y_room == "bedroom_or_bathroom").astype(int)
        self.lr_pipe_.fit(X[:, self.lr_idx], y_lr)
        self.csi_pipe_.fit(X[:, self.csi_idx], y_csi)
        return self

    def predict(self, X: np.ndarray) -> np.ndarray:
        p_lr = self.lr_pipe_.predict_proba(X[:, self.lr_idx])[:, 1]
        p_csi = self.csi_pipe_.predict_proba(X[:, self.csi_idx])[:, 1]
        out = np.full(len(X), "none", dtype=object)
        active = np.maximum(p_lr, p_csi) >= 0.5
        choose_lr = active & (p_lr >= p_csi)
        choose_csi = active & (p_csi > p_lr)
        out[choose_lr] = "livingroom"
        out[choose_csi] = "bedroom_or_bathroom"
        return out


def canonicalize_room(room: str) -> str:
    """Map room names onto the 3-class target space matching Phase 6 ground truth."""
    r = str(room).strip().lower()
    if r in ("bedroom", "bathroom", "bedroom_or_bathroom"):
        return "bedroom_or_bathroom"
    if r in ("livingroom", "livingroom_router_zone"):
        return "livingroom"
    return "none"


def verify_leak_free_splits(
    df: pd.DataFrame,
    splits: list[tuple[np.ndarray, np.ndarray]],
    *,
    min_gap_s: float = 5.0,
) -> None:
    """Assert zero session overlap and minimum temporal separation across every fold."""
    if not splits:
        raise ValueError("No cross-validation splits generated (need >= 2 distinct sessions).")

    sessions = df["session_id"].astype(str).to_numpy()
    ts_ns = pd.to_datetime(df["bucket_ts"], utc=True).astype("datetime64[ns, UTC]").astype(np.int64).to_numpy()
    ts_s = ts_ns.astype(np.float64) / 1e9

    seen_test: list[int] = []
    for fold_idx, (train_idx, test_idx) in enumerate(splits):
        if len(train_idx) == 0 or len(test_idx) == 0:
            raise AssertionError(f"Fold {fold_idx} has empty train or test partition.")
        if set(train_idx.tolist()) & set(test_idx.tolist()):
            raise AssertionError(f"Fold {fold_idx} shares row indices between train and test.")
        train_sess = set(sessions[train_idx].tolist())
        test_sess = set(sessions[test_idx].tolist())
        overlap = train_sess & test_sess
        if overlap:
            raise AssertionError(f"Leakage detected in fold {fold_idx}: shared session_id(s) {overlap}")

        # Verify every test timestamp is at least min_gap_s away from every train timestamp
        train_t = ts_s[train_idx]
        test_t = ts_s[test_idx]
        min_dist = float(np.min(np.abs(test_t[:, None] - train_t[None, :])))
        if min_dist <= min_gap_s:
            raise AssertionError(
                f"Temporal boundary leakage in fold {fold_idx}: closest train-test pair is {min_dist:.2f}s (<= {min_gap_s}s)"
            )
        seen_test.extend(test_idx.tolist())

    if sorted(seen_test) != list(range(len(df))):
        raise AssertionError("LOSO test folds do not form an exact partition of the dataset.")


def compute_eval_metrics(
    *,
    y_occ_true: np.ndarray,
    y_occ_pred: np.ndarray,
    y_room_true: np.ndarray,
    y_room_pred: np.ndarray,
) -> dict[str, Any]:
    """Compute honest Phase-6-parity occupancy & room attribution metrics."""
    y_t = np.asarray(y_occ_true, dtype=bool)
    y_p = np.asarray(y_occ_pred, dtype=bool)
    r_t = np.asarray([canonicalize_room(x) for x in y_room_true], dtype=object)
    r_p = np.asarray([canonicalize_room(x) for x in y_room_pred], dtype=object)

    n = int(len(y_t))
    occ_gt = int(np.sum(y_t))
    emp_gt = int(np.sum(~y_t))

    tp = int(np.sum(y_t & y_p))
    fp = int(np.sum((~y_t) & y_p))
    fn = int(np.sum(y_t & (~y_p)))
    tn = int(np.sum((~y_t) & (~y_p)))

    prec = round(100.0 * tp / (tp + fp), 1) if (tp + fp) > 0 else None
    rec = round(100.0 * tp / (tp + fn), 1) if (tp + fn) > 0 else None
    f1 = round(100.0 * (2.0 * tp) / (2 * tp + fp + fn), 1) if (2 * tp + fp + fn) > 0 else None
    fpr = round(100.0 * fp / (fp + tn), 1) if (fp + tn) > 0 else None

    room_correct = int(np.sum(y_t & (r_p == r_t)))
    room_acc = round(100.0 * room_correct / occ_gt, 1) if occ_gt > 0 else None

    present_labels = [c for c in ROOM_CLASSES if np.any(r_t == c)]
    room_macro_f1 = (
        round(100.0 * float(f1_score(r_t, r_p, labels=present_labels, average="macro", zero_division=0)), 1)
        if present_labels
        else None
    )

    return {
        "labeled_seconds": n,
        "occupied_gt_seconds": occ_gt,
        "empty_gt_seconds": emp_gt,
        "tp": tp,
        "fp": fp,
        "fn": fn,
        "tn": tn,
        "precision_pct": prec,
        "recall_pct": rec,
        "f1_pct": f1,
        "false_alarm_rate_pct": fpr,
        "room_correct_seconds": room_correct,
        "room_accuracy_pct": room_acc,
        "room_macro_f1_pct": room_macro_f1,
    }


def _evaluate_loso_room_model(
    df: pd.DataFrame,
    splits: list[tuple[np.ndarray, np.ndarray]],
    *,
    model_name: str,
    feature_set: str,
    compute_importance: bool = False,
    perm_repeats: int = 10,
) -> tuple[np.ndarray, np.ndarray, list[dict[str, Any]]]:
    """Train & evaluate a 3-class room classifier strictly out-of-fold via LOSO.

    Returns (oof_pred_room, oof_pred_occupied, importance_rows).
    """
    feat_cols = select_feature_columns(feature_set)
    X = df[feat_cols].to_numpy(dtype=np.float64)
    y_room = np.asarray([canonicalize_room(r) for r in df["expected_room"]], dtype=object)

    oof_room = np.empty(len(df), dtype=object)
    imp_accum = np.zeros(len(feat_cols), dtype=np.float64)
    imp_folds = 0

    is_factored = model_name in FACTORED_MODEL_NAMES
    lr_cols_set = set(SENSOR01_FEATURES) | (set(VISION_FEATURES) if feature_set == "full_multimodal" else set())
    csi_cols_set = set(CSI_FEATURES)
    lr_idx = [i for i, c in enumerate(feat_cols) if c in lr_cols_set]
    csi_idx = [i for i, c in enumerate(feat_cols) if c in csi_cols_set]

    for fold_idx, (train_idx, test_idx) in enumerate(splits):
        if is_factored:
            pipe: Any = RoomFactoredClassifier(
                model_name,
                lr_idx=lr_idx,
                csi_idx=csi_idx,
                random_state=42 + fold_idx,
            )
        else:
            pipe = make_model_pipeline(model_name, random_state=42 + fold_idx)
        pipe.fit(X[train_idx], y_room[train_idx])
        preds = pipe.predict(X[test_idx])
        oof_room[test_idx] = preds

        if compute_importance:
            # Held-out permutation importance ONLY on unseen test fold (zero training leakage)
            perm = permutation_importance(
                pipe,
                X[test_idx],
                y_room[test_idx],
                scoring="f1_macro",
                n_repeats=perm_repeats,
                random_state=42 + fold_idx,
                n_jobs=1,
            )
            imp_accum += perm.importances_mean
            imp_folds += 1

    oof_occ = oof_room != "none"
    imp_rows: list[dict[str, Any]] = []
    if compute_importance and imp_folds > 0:
        mean_imp = imp_accum / imp_folds
        for feat, val in sorted(zip(feat_cols, mean_imp), key=lambda kv: kv[1], reverse=True):
            modality = (
                "vision_cam01"
                if feat.startswith("cam_")
                else ("wifi_csi_peer_local" if feat.startswith("csi_") else "sensor01_livingroom")
            )
            imp_rows.append(
                {
                    "model_name": model_name,
                    "feature_set": feature_set,
                    "feature_name": feat,
                    "modality": modality,
                    "perm_f1_macro_drop": round(float(val), 4),
                }
            )
    return oof_room, oof_occ, imp_rows


def _evaluate_loso_binary_model(
    df: pd.DataFrame,
    splits: list[tuple[np.ndarray, np.ndarray]],
    *,
    model_name: str,
    feature_set: str,
) -> np.ndarray:
    """Train & evaluate a dedicated binary occupancy classifier strictly out-of-fold."""
    feat_cols = select_feature_columns(feature_set)
    X = df[feat_cols].to_numpy(dtype=np.float64)
    y_occ = df["expected_occupied"].to_numpy(dtype=bool)

    oof_occ = np.zeros(len(df), dtype=bool)
    for fold_idx, (train_idx, test_idx) in enumerate(splits):
        pipe = make_model_pipeline(model_name, random_state=42 + fold_idx)
        pipe.fit(X[train_idx], y_occ[train_idx])
        oof_occ[test_idx] = pipe.predict(X[test_idx]).astype(bool)
    return oof_occ


@dataclasses.dataclass
class BenchmarkResults:
    dataset: pd.DataFrame
    summary_df: pd.DataFrame
    by_session_df: pd.DataFrame
    by_scenario_df: pd.DataFrame
    by_lighting_df: pd.DataFrame
    confusion_df: pd.DataFrame
    importance_df: pd.DataFrame
    failures_df: pd.DataFrame
    best_camera_free_key: tuple[str, str]
    best_full_key: tuple[str, str]


def run_loso_benchmark(df: pd.DataFrame, *, perm_repeats: int = 10) -> BenchmarkResults:
    """Run full leak-free Leave-One-Session-Out evaluation across models & feature sets."""
    if df.empty:
        raise ValueError("Feature dataset is empty — record labeled sessions first.")

    sessions = df["session_id"].astype(str).to_numpy()
    unique_sessions = sorted(df["session_id"].astype(str).unique().tolist())
    if len(unique_sessions) < 2:
        raise ValueError(f"Need >= 2 distinct sessions for leak-free LOSO splits; found {len(unique_sessions)}.")

    logo = LeaveOneGroupOut()
    splits = list(logo.split(df, groups=sessions))
    verify_leak_free_splits(df, splits)

    y_occ_true = df["expected_occupied"].to_numpy(dtype=bool)
    y_room_true = np.asarray([canonicalize_room(r) for r in df["expected_room"]], dtype=object)

    rule_occ = df["rule_pred_occupied"].to_numpy(dtype=bool)
    rule_room = np.asarray([canonicalize_room(r) for r in df["rule_pred_room"]], dtype=object)

    summary_rows: list[dict[str, Any]] = []
    by_session_rows: list[dict[str, Any]] = []
    by_scenario_rows: list[dict[str, Any]] = []
    by_lighting_rows: list[dict[str, Any]] = []
    importance_rows: list[dict[str, Any]] = []

    oof_predictions: dict[tuple[str, str], tuple[np.ndarray, np.ndarray]] = {
        ("phase6_rules", "fused_rule_baseline"): (rule_room, rule_occ),
    }

    # 1. Phase 6 deterministic rule baseline (exact same 279 seconds)
    base_metrics = compute_eval_metrics(
        y_occ_true=y_occ_true,
        y_occ_pred=rule_occ,
        y_room_true=y_room_true,
        y_room_pred=rule_room,
    )
    summary_rows.append(
        {
            "task": "room_3class",
            "model_name": "phase6_rules",
            "feature_set": "fused_rule_baseline",
            "n_features": 0,
            "camera_used": True,
            **base_metrics,
        }
    )

    # 2. All ML models x modality ablation subsets (3-class unified + room-factored + dedicated binary)
    for feature_set in ABLATION_FEATURE_SETS:
        feat_cols = select_feature_columns(feature_set)
        uses_cam = any(c.startswith("cam_") for c in feat_cols)
        models_for_fs = list(MODEL_NAMES) + (
            list(FACTORED_MODEL_NAMES) if feature_set in ("full_multimodal", "camera_free") else []
        )
        for model_name in models_for_fs:
            # Compute held-out permutation importance for camera_free & full_multimodal models
            want_imp = feature_set in ("camera_free", "full_multimodal")
            pred_room, pred_occ, imp = _evaluate_loso_room_model(
                df,
                splits,
                model_name=model_name,
                feature_set=feature_set,
                compute_importance=want_imp,
                perm_repeats=perm_repeats,
            )
            oof_predictions[(model_name, feature_set)] = (pred_room, pred_occ)
            importance_rows.extend(imp)

            m_room = compute_eval_metrics(
                y_occ_true=y_occ_true,
                y_occ_pred=pred_occ,
                y_room_true=y_room_true,
                y_room_pred=pred_room,
            )
            summary_rows.append(
                {
                    "task": "room_3class",
                    "model_name": model_name,
                    "feature_set": feature_set,
                    "n_features": len(feat_cols),
                    "camera_used": uses_cam,
                    **m_room,
                }
            )

            # Dedicated binary occupancy head for full_multimodal & camera_free (non-factored models)
            if feature_set in ("full_multimodal", "camera_free") and model_name in MODEL_NAMES:
                bin_occ = _evaluate_loso_binary_model(
                    df,
                    splits,
                    model_name=model_name,
                    feature_set=feature_set,
                )
                m_bin = compute_eval_metrics(
                    y_occ_true=y_occ_true,
                    y_occ_pred=bin_occ,
                    y_room_true=y_room_true,
                    y_room_pred=pred_room,
                )
                m_bin["room_correct_seconds"] = None
                m_bin["room_accuracy_pct"] = None
                m_bin["room_macro_f1_pct"] = None
                summary_rows.append(
                    {
                        "task": "binary_occupancy",
                        "model_name": model_name,
                        "feature_set": feature_set,
                        "n_features": len(feat_cols),
                        "camera_used": uses_cam,
                        **m_bin,
                    }
                )

    summary_df = pd.DataFrame(summary_rows)

    # Identify top out-of-fold camera_free & full_multimodal 3-class models by Room Macro-F1 then Occupancy F1
    room_only = summary_df[summary_df["task"] == "room_3class"]
    cf_candidates = room_only[room_only["feature_set"] == "camera_free"].sort_values(
        ["room_macro_f1_pct", "f1_pct"], ascending=[False, False]
    )
    full_candidates = room_only[room_only["feature_set"] == "full_multimodal"].sort_values(
        ["room_macro_f1_pct", "f1_pct"], ascending=[False, False]
    )
    best_cf = (str(cf_candidates.iloc[0]["model_name"]), "camera_free")
    best_full = (str(full_candidates.iloc[0]["model_name"]), "full_multimodal")

    # Models to slice deeply by session, scenario, lighting, confusion matrix
    focus_keys: list[tuple[str, str]] = [
        ("phase6_rules", "fused_rule_baseline"),
        best_cf,
        best_full,
    ]
    # Also include every model's camera_free & full_multimodal in per-session table for full transparency
    all_multimodal_models = list(MODEL_NAMES) + list(FACTORED_MODEL_NAMES)
    session_keys = [("phase6_rules", "fused_rule_baseline")] + [
        (m, fs) for fs in ("camera_free", "full_multimodal") for m in all_multimodal_models
    ]

    for model_name, feature_set in session_keys:
        p_room, p_occ = oof_predictions[(model_name, feature_set)]
        for sid in unique_sessions:
            mask = sessions == sid
            m = compute_eval_metrics(
                y_occ_true=y_occ_true[mask],
                y_occ_pred=p_occ[mask],
                y_room_true=y_room_true[mask],
                y_room_pred=p_room[mask],
            )
            by_session_rows.append(
                {
                    "session_id": sid,
                    "model_name": model_name,
                    "feature_set": feature_set,
                    **m,
                }
            )

    # Per-scenario breakdown for Phase 6 baseline + all camera_free & full_multimodal models
    scenarios = sorted(df["scenario_code"].astype(str).unique().tolist())
    scen_arr = df["scenario_code"].astype(str).to_numpy()
    for model_name, feature_set in session_keys:
        p_room, p_occ = oof_predictions[(model_name, feature_set)]
        for sc in scenarios:
            mask = scen_arr == sc
            exp_occ = bool(y_occ_true[mask][0])
            exp_room = str(y_room_true[mask][0])
            n_sc = int(np.sum(mask))
            if exp_occ:
                correct_n = int(np.sum(p_room[mask] == exp_room))
            else:
                correct_n = int(np.sum(~p_occ[mask]))
            by_scenario_rows.append(
                {
                    "scenario_code": sc,
                    "expected_room": exp_room,
                    "expected_occupied": exp_occ,
                    "model_name": model_name,
                    "feature_set": feature_set,
                    "labeled_seconds": n_sc,
                    "correct_seconds": correct_n,
                    "scenario_correct_pct": round(100.0 * correct_n / n_sc, 1) if n_sc > 0 else None,
                    "pred_occupied_rate_pct": round(100.0 * float(np.mean(p_occ[mask])), 1) if n_sc > 0 else None,
                }
            )

    # Lighting-stratified breakdown (e.g. LIT vs DIM vs PITCH_DARK)
    regimes = sorted(df["lighting_regime"].astype(str).unique().tolist())
    reg_arr = df["lighting_regime"].astype(str).to_numpy()
    for model_name, feature_set in session_keys:
        p_room, p_occ = oof_predictions[(model_name, feature_set)]
        for reg in regimes:
            mask = reg_arr == reg
            m = compute_eval_metrics(
                y_occ_true=y_occ_true[mask],
                y_occ_pred=p_occ[mask],
                y_room_true=y_room_true[mask],
                y_room_pred=p_room[mask],
            )
            by_lighting_rows.append(
                {
                    "lighting_regime": reg,
                    "model_name": model_name,
                    "feature_set": feature_set,
                    **m,
                }
            )

    # Confusion matrices for focus models (Phase 6 baseline, best camera-free, best full multimodal)
    cm_rows: list[dict[str, Any]] = []
    seen_focus: set[tuple[str, str]] = set()
    for key in focus_keys:
        if key in seen_focus:
            continue
        seen_focus.add(key)
        model_name, feature_set = key
        p_room, _ = oof_predictions[key]
        for true_c in ROOM_CLASSES:
            for pred_c in ROOM_CLASSES:
                cnt = int(np.sum((y_room_true == true_c) & (p_room == pred_c)))
                cm_rows.append(
                    {
                        "model_name": model_name,
                        "feature_set": feature_set,
                        "true_room": true_c,
                        "pred_room": pred_c,
                        "seconds": cnt,
                    }
                )

    # Detailed failure-case audit for best camera-free model
    cf_room, cf_occ = oof_predictions[best_cf]
    fail_rows: list[dict[str, Any]] = []
    for i in range(len(df)):
        t_room = str(y_room_true[i])
        p_room_i = str(cf_room[i])
        if t_room == p_room_i:
            continue
        if t_room == "none" and p_room_i != "none":
            err_type = "FALSE_ALARM"
        elif t_room != "none" and p_room_i == "none":
            err_type = "MISSED_OCCUPANCY"
        else:
            err_type = "WRONG_ROOM"
        fail_rows.append(
            {
                "bucket_ts": df.at[i, "bucket_ts"],
                "session_id": str(df.at[i, "session_id"]),
                "scenario_code": str(df.at[i, "scenario_code"]),
                "lighting_regime": str(df.at[i, "lighting_regime"]),
                "model_name": best_cf[0],
                "feature_set": best_cf[1],
                "true_room": t_room,
                "pred_room": p_room_i,
                "error_type": err_type,
                "rule_pred_room": str(rule_room[i]),
                "lr_pir_duty_5s": round(float(df.at[i, "lr_pir_duty_5s"]), 3),
                "lr_us_near_rate_5s": round(float(df.at[i, "lr_us_near_rate_5s"]), 3),
                "csi_static_z_mean_5s": round(float(df.at[i, "csi_static_z_mean_5s"]), 2),
                "csi_instant_z_max_5s": round(float(df.at[i, "csi_instant_z_max_5s"]), 2),
                "csi_rssi_span_5s": round(float(df.at[i, "csi_rssi_span_5s"]), 2),
                "cam_person_5s": round(float(df.at[i, "cam_person_5s"]), 1),
            }
        )

    return BenchmarkResults(
        dataset=df,
        summary_df=summary_df,
        by_session_df=pd.DataFrame(by_session_rows),
        by_scenario_df=pd.DataFrame(by_scenario_rows),
        by_lighting_df=pd.DataFrame(by_lighting_rows),
        confusion_df=pd.DataFrame(cm_rows),
        importance_df=pd.DataFrame(importance_rows),
        failures_df=pd.DataFrame(fail_rows),
        best_camera_free_key=best_cf,
        best_full_key=best_full,
    )


def write_results_to_duckdb(results: BenchmarkResults, db_path: pathlib.Path = DEFAULT_DB_PATH) -> None:
    """Persist Phase 7 Gold evaluation tables into local DuckDB."""
    evaluated_at = datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")
    con = connect_with_retry(db_path, read_only=False)
    try:
        con.execute("CREATE SCHEMA IF NOT EXISTS gold;")
        tables = {
            "gold.ml_eval_summary": results.summary_df,
            "gold.ml_eval_by_session": results.by_session_df,
            "gold.ml_eval_by_scenario": results.by_scenario_df,
            "gold.ml_eval_by_lighting": results.by_lighting_df,
            "gold.ml_confusion_matrix": results.confusion_df,
            "gold.ml_feature_importance": results.importance_df,
            "gold.ml_failure_cases": results.failures_df,
        }
        for table_name, pdf in tables.items():
            out_df = pdf.copy()
            out_df["evaluated_at"] = evaluated_at
            con.register("_tmp_ml_df", out_df)
            con.execute(f"CREATE OR REPLACE TABLE {table_name} AS SELECT * FROM _tmp_ml_df")
            con.unregister("_tmp_ml_df")
    finally:
        con.close()


def _fmt_pct(val: Any) -> str:
    if val is None or (isinstance(val, float) and np.isnan(val)):
        return "   n/a"
    return f"{float(val):5.1f}%"


def print_benchmark_report(res: BenchmarkResults) -> None:
    """Print clean, honest Phase 7 LOSO benchmark tables to stdout."""
    df = res.dataset
    n_sess = df["session_id"].nunique()
    print(f"\n=== TillYes Phase 7 Leak-Free LOSO ML Benchmark ({len(df)} s across {n_sess} sessions) ===")
    for sid, grp in df.groupby("session_id"):
        print(
            f"  - {sid}: {len(grp)} s | regimes={sorted(grp['lighting_regime'].unique().tolist())} | "
            f"scenarios={sorted(grp['scenario_code'].unique().tolist())}"
        )

    print("\n--- 1. Overall Out-of-Fold Benchmark (3-Class Room Attribution + Derived Occupancy) ---")
    r3 = res.summary_df[res.summary_df["task"] == "room_3class"].copy()
    print(
        f"{'Model':<14} {'Feature Set':<20} {'Cam?':>4} {'TP':>4} {'FP':>4} {'FN':>4} {'TN':>4} "
        f"{'Prec':>7} {'Recall':>7} {'OccF1':>7} {'FPR':>7} {'RoomAcc':>8} {'MacroF1':>8}"
    )
    print("-" * 107)
    for _, r in r3.iterrows():
        print(
            f"{r['model_name']:<14} {r['feature_set']:<20} {'YES' if r['camera_used'] else 'NO':>4} "
            f"{int(r['tp']):>4} {int(r['fp']):>4} {int(r['fn']):>4} {int(r['tn']):>4} "
            f"{_fmt_pct(r['precision_pct']):>7} {_fmt_pct(r['recall_pct']):>7} {_fmt_pct(r['f1_pct']):>7} "
            f"{_fmt_pct(r['false_alarm_rate_pct']):>7} {_fmt_pct(r['room_accuracy_pct']):>8} "
            f"{_fmt_pct(r['room_macro_f1_pct']):>8}"
        )

    print("\n--- 2. Dedicated Binary Occupancy Head (Full vs. Camera-Free) ---")
    rb = res.summary_df[res.summary_df["task"] == "binary_occupancy"].copy()
    print(f"{'Model':<14} {'Feature Set':<20} {'Cam?':>4} {'TP':>4} {'FP':>4} {'FN':>4} {'TN':>4} {'Prec':>7} {'Recall':>7} {'OccF1':>7} {'FPR':>7}")
    print("-" * 89)
    for _, r in rb.iterrows():
        print(
            f"{r['model_name']:<14} {r['feature_set']:<20} {'YES' if r['camera_used'] else 'NO':>4} "
            f"{int(r['tp']):>4} {int(r['fp']):>4} {int(r['fn']):>4} {int(r['tn']):>4} "
            f"{_fmt_pct(r['precision_pct']):>7} {_fmt_pct(r['recall_pct']):>7} {_fmt_pct(r['f1_pct']):>7} "
            f"{_fmt_pct(r['false_alarm_rate_pct']):>7}"
        )

    print(
        f"\n--- 3. Per-Held-Out-Session Generalization "
        f"(Baseline vs. Best Camera-Free {res.best_camera_free_key[0]} vs. Best Full {res.best_full_key[0]}) ---"
    )
    focus = [
        ("phase6_rules", "fused_rule_baseline"),
        res.best_camera_free_key,
        res.best_full_key,
    ]
    sub_s = res.by_session_df[
        res.by_session_df.apply(lambda r: (r["model_name"], r["feature_set"]) in focus, axis=1)
    ]
    print(f"{'Held-Out Session':<23} {'Model':<14} {'Feature Set':<20} {'OccF1':>7} {'FPR':>7} {'RoomAcc':>8} {'MacroF1':>8}")
    print("-" * 92)
    for _, r in sub_s.sort_values(["session_id", "feature_set"]).iterrows():
        print(
            f"{r['session_id']:<23} {r['model_name']:<14} {r['feature_set']:<20} "
            f"{_fmt_pct(r['f1_pct']):>7} {_fmt_pct(r['false_alarm_rate_pct']):>7} "
            f"{_fmt_pct(r['room_accuracy_pct']):>8} {_fmt_pct(r['room_macro_f1_pct']):>8}"
        )

    print("\n--- 4. Per-Scenario Correctness (Phase 6 Rules vs. Best Camera-Free vs. Best Full) ---")
    piv = res.by_scenario_df[
        res.by_scenario_df.apply(lambda r: (r["model_name"], r["feature_set"]) in focus, axis=1)
    ].copy()
    piv["label"] = piv["model_name"] + ":" + piv["feature_set"]
    table = piv.pivot_table(index=["scenario_code", "labeled_seconds"], columns="label", values="scenario_correct_pct")
    print(table.to_string())

    print("\n--- 5. Lighting Regime Breakdown (Camera-Free vs. Full vs. Rules) ---")
    sub_l = res.by_lighting_df[
        res.by_lighting_df.apply(lambda r: (r["model_name"], r["feature_set"]) in focus, axis=1)
    ]
    print(f"{'Regime':<12} {'N(s)':>4} {'Model':<14} {'Feature Set':<20} {'OccF1':>7} {'FPR':>7} {'RoomAcc':>8} {'MacroF1':>8}")
    print("-" * 86)
    for _, r in sub_l.sort_values(["lighting_regime", "feature_set"]).iterrows():
        print(
            f"{r['lighting_regime']:<12} {int(r['labeled_seconds']):>4} {r['model_name']:<14} {r['feature_set']:<20} "
            f"{_fmt_pct(r['f1_pct']):>7} {_fmt_pct(r['false_alarm_rate_pct']):>7} "
            f"{_fmt_pct(r['room_accuracy_pct']):>8} {_fmt_pct(r['room_macro_f1_pct']):>8}"
        )

    print(f"\n--- 6. 3x3 Out-of-Fold Confusion Matrix (Best Camera-Free: {res.best_camera_free_key[0]}) ---")
    cm_cf = res.confusion_df[
        (res.confusion_df["model_name"] == res.best_camera_free_key[0])
        & (res.confusion_df["feature_set"] == "camera_free")
    ]
    cm_piv = cm_cf.pivot(index="true_room", columns="pred_room", values="seconds").reindex(
        index=list(ROOM_CLASSES), columns=list(ROOM_CLASSES), fill_value=0
    )
    print(cm_piv.to_string())

    print(f"\n--- 7. Top 10 Held-Out Permutation Feature Importances ({res.best_camera_free_key[0]} camera_free) ---")
    imp_cf = res.importance_df[
        (res.importance_df["model_name"] == res.best_camera_free_key[0])
        & (res.importance_df["feature_set"] == "camera_free")
    ].head(10)
    for _, r in imp_cf.iterrows():
        print(f"  {r['feature_name']:<26} ({r['modality']:<20})  mean_macro_f1_drop = {r['perm_f1_macro_drop']:+.4f}")

    print(f"\n--- 8. Failure-Case Audit ({res.best_camera_free_key[0]} camera_free: {len(res.failures_df)}/{len(df)} s) ---")
    if not res.failures_df.empty:
        grp = (
            res.failures_df.groupby(["scenario_code", "error_type", "true_room", "pred_room"])
            .size()
            .reset_index(name="seconds")
            .sort_values("seconds", ascending=False)
        )
        print(grp.to_string(index=False))


def main() -> int:
    parser = argparse.ArgumentParser(description="TillYes Phase 7 Leak-Free LOSO ML Benchmark & Camera-Free Ablation")
    parser.add_argument("--db", type=pathlib.Path, default=DEFAULT_DB_PATH, help="DuckDB database path")
    parser.add_argument(
        "--topology",
        default="peer_local",
        help="Filter ground-truth labels to link_topology (default: peer_local; pass 'all' for all)",
    )
    parser.add_argument(
        "--write-duckdb",
        action="store_true",
        help="Persist Phase 7 Gold evaluation tables into DuckDB for Streamlit Dashboard",
    )
    args = parser.parse_args()

    topo = None if args.topology.strip().lower() == "all" else args.topology.strip().lower()
    df = load_labeled_feature_dataset(args.db, topology=topo)
    res = run_loso_benchmark(df)
    print_benchmark_report(res)

    if args.write_duckdb:
        write_results_to_duckdb(res, args.db)
        print(f"\n[GOLD] Persisted 7 Phase 7 ML evaluation tables to {args.db}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
