#!/usr/bin/env python3
"""TillYes Home Guardian — Phase 3 Reproducible DuckDB Medallion Builder.

Executes schema.sql (bronze DDL) and transform.sql (silver + gold rebuild)
against the local DuckDB file at database/home_guardian.duckdb.

Usage:
  .venv/bin/python data_pipeline/build_medallion.py
  .venv/bin/python data_pipeline/build_medallion.py --db database/home_guardian.duckdb
"""

from __future__ import annotations

import argparse
import pathlib
import time
from typing import Any

import duckdb

REPO_ROOT = pathlib.Path(__file__).resolve().parents[1]
DEFAULT_DB_PATH = REPO_ROOT / "database" / "home_guardian.duckdb"
SCHEMA_SQL_PATH = pathlib.Path(__file__).resolve().parent / "schema.sql"
TRANSFORM_SQL_PATH = pathlib.Path(__file__).resolve().parent / "transform.sql"


def connect_with_retry(
    db_path: pathlib.Path,
    *,
    read_only: bool = False,
    retries: int = 8,
    base_delay_s: float = 0.08,
) -> duckdb.DuckDBPyConnection:
    """Open DuckDB with brief exponential backoff to coexist cleanly with short writer batches."""
    if not read_only:
        db_path.parent.mkdir(parents=True, exist_ok=True)
    last_err: Exception | None = None
    for attempt in range(retries):
        try:
            return duckdb.connect(str(db_path), read_only=read_only)
        except duckdb.IOException as exc:
            last_err = exc
            if attempt + 1 < retries:
                time.sleep(base_delay_s * (1.5**attempt))
    assert last_err is not None
    raise last_err


def init_schema(db_path: pathlib.Path = DEFAULT_DB_PATH) -> None:
    """Ensure bronze/silver/gold schemas and bronze.mqtt_raw table exist."""
    sql = SCHEMA_SQL_PATH.read_text(encoding="utf-8")
    con = connect_with_retry(db_path, read_only=False)
    try:
        con.execute(sql)
    finally:
        con.close()


def rebuild_medallion(db_path: pathlib.Path = DEFAULT_DB_PATH) -> dict[str, int]:
    """Run schema.sql + transform.sql and return row counts across all medallion layers."""
    schema_sql = SCHEMA_SQL_PATH.read_text(encoding="utf-8")
    transform_sql = TRANSFORM_SQL_PATH.read_text(encoding="utf-8")
    con = connect_with_retry(db_path, read_only=False)
    try:
        con.execute(schema_sql)
        con.execute(transform_sql)
        tables = [
            "bronze.mqtt_raw",
            "bronze.ground_truth_labels",
            "silver.malformed_raw",
            "silver.device_status",
            "silver.sensor_readings",
            "silver.vision_detections",
            "silver.csi_readings",
            "gold.activity_1m",
            "gold.occupancy_sessions",
            "gold.zone_transitions",
            "gold.false_alarm_breakdown",
            "gold.device_health_hourly",
            "gold.vision_trigger_accuracy",
            "gold.csi_activity_1m",
            "gold.room_presence_1m",
            "gold.fused_home_timeline",
            "gold.fused_room_episodes",
            "gold.fusion_ablation_summary",
            "gold.fusion_eval_summary",
            "gold.fusion_eval_by_scenario",
        ]
        counts: dict[str, int] = {}
        for tbl in tables:
            row = con.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()
            counts[tbl] = int(row[0]) if row else 0
        return counts
    finally:
        con.close()


def fetch_quality_snapshot(db_path: pathlib.Path = DEFAULT_DB_PATH) -> dict[str, Any]:
    """Return a compact dictionary of Silver/Gold data quality metrics for CLI reporting."""
    con = connect_with_retry(db_path, read_only=True)
    try:
        dist_tags = con.execute(
            """
            SELECT distance_filter_tag, COUNT(*) AS n
            FROM silver.sensor_readings
            GROUP BY distance_filter_tag
            ORDER BY n DESC
            """
        ).fetchall()
        sessions = con.execute(
            """
            SELECT session_class, COUNT(*) AS n, ROUND(SUM(duration_s), 1) AS total_s
            FROM gold.occupancy_sessions
            GROUP BY session_class
            ORDER BY n DESC
            """
        ).fetchall()
        false_alarms = con.execute(
            """
            SELECT
                COALESCE(SUM(total_raw_events), 0),
                COALESCE(SUM(false_sound_do_stuck_events), 0),
                COALESCE(SUM(verified_real_sound_events), 0),
                COALESCE(SUM(ultrasonic_spikes_removed), 0),
                COALESCE(SUM(ultrasonic_fast_crossings_preserved), 0),
                COALESCE(SUM(ultrasonic_real_steps_preserved), 0)
            FROM gold.false_alarm_breakdown
            """
        ).fetchone()
        csi_tags = con.execute(
            """
            SELECT csi_geometry_tag, COUNT(*) AS n
            FROM silver.csi_readings
            GROUP BY csi_geometry_tag
            ORDER BY n DESC
            """
        ).fetchall()
        fusion_rules = con.execute(
            """
            SELECT decision_rule, COUNT(*) AS n
            FROM gold.fused_home_timeline
            GROUP BY decision_rule
            ORDER BY n DESC
            """
        ).fetchall()
        return {
            "distance_filter_tags": dict(dist_tags),
            "csi_geometry_tags": dict(csi_tags),
            "fusion_rules": dict(fusion_rules),
            "session_classes": [(r[0], int(r[1]), float(r[2] or 0.0)) for r in sessions],
            "false_alarm_totals": {
                "total_raw_events": int(false_alarms[0]),
                "false_sound_do_stuck_events": int(false_alarms[1]),
                "verified_real_sound_events": int(false_alarms[2]),
                "ultrasonic_spikes_removed": int(false_alarms[3]),
                "ultrasonic_fast_crossings_preserved": int(false_alarms[4]),
                "ultrasonic_real_steps_preserved": int(false_alarms[5]),
            },
        }
    finally:
        con.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Rebuild DuckDB Silver & Gold medallion layers")
    parser.add_argument(
        "--db",
        type=pathlib.Path,
        default=DEFAULT_DB_PATH,
        help=f"Path to DuckDB file (default: {DEFAULT_DB_PATH})",
    )
    args = parser.parse_args()

    t0 = time.perf_counter()
    counts = rebuild_medallion(args.db)
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    snap = fetch_quality_snapshot(args.db)

    print(f"Medallion rebuild complete in {elapsed_ms:.1f} ms -> {args.db}")
    print("\nLayer row counts:")
    for tbl, cnt in counts.items():
        print(f"  {tbl:<28} {cnt:>8}")

    print("\nSilver ultrasonic filter breakdown:")
    for tag, cnt in snap["distance_filter_tags"].items():
        print(f"  {tag:<28} {cnt:>8}")

    if snap.get("csi_geometry_tags"):
        print("\nSilver Wi-Fi CSI geometry breakdown:")
        for tag, cnt in snap["csi_geometry_tags"].items():
            print(f"  {tag:<28} {cnt:>8}")

    print("\nGold occupancy sessions:")
    for cls, cnt, dur in snap["session_classes"]:
        print(f"  {cls:<28} {cnt:>4} sessions ({dur:.1f} s)")

    fa = snap["false_alarm_totals"]
    print("\nGold false-alarm audit:")
    for k, v in fa.items():
        print(f"  {k:<36} {v:>8}")

    if snap.get("fusion_rules"):
        print("\nGold Phase 6 fusion decision rules (1 s timeline):")
        for rule, cnt in snap["fusion_rules"].items():
            print(f"  {rule:<42} {cnt:>8}")


if __name__ == "__main__":
    main()
