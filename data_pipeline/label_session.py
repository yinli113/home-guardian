#!/usr/bin/env python3
"""TillYes Home Guardian — Phase 6 Step 4 Local Ground-Truth Scenario Labeler & Evaluator.

100% local-first bridge from Phase 6 transparent rule-based fusion to Phase 7 ML:
  - Records session-isolated human ground-truth scenario intervals into gitignored
    `database/bronze/ground_truth_labels.jsonl` AND `bronze.ground_truth_labels`
    in `database/home_guardian.duckdb`.
  - Keeps every label tagged with `session_id` and `link_topology` so Phase 7 ML
    splits strictly by session / day (zero temporal leakage across adjacent seconds).
  - Supports hands-free voice-guided walk-tests (`--guided --speak`), interactive
    manual tagging (`--interactive`), idempotent JSONL reload (`--load-jsonl`),
    and honest precision / recall / F1 / false-alarm / room-accuracy evaluation (`--eval`).

Usage:
  # List standard walk-test scenarios:
  .venv/bin/python data_pipeline/label_session.py --list-scenarios

  # Hands-free 3-minute guided walk-test with macOS voice prompts:
  .venv/bin/python data_pipeline/label_session.py --guided --speak --topology peer_local

  # Interactive manual start/stop labeling:
  .venv/bin/python data_pipeline/label_session.py --interactive --topology peer_local

  # Print honest single-modality vs. fused rule-based evaluation tables:
  .venv/bin/python data_pipeline/label_session.py --eval
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime
import hashlib
import json
import pathlib
import platform
import subprocess
import sys
import time
from typing import Any, Iterable

REPO_ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from data_pipeline.build_medallion import (  # noqa: E402
    DEFAULT_DB_PATH,
    connect_with_retry,
    init_schema,
    rebuild_medallion,
)

DEFAULT_LABELS_JSONL = REPO_ROOT / "database" / "bronze" / "ground_truth_labels.jsonl"


@dataclasses.dataclass(frozen=True)
class ScenarioSpec:
    code: str
    expected_room: str
    expected_occupied: bool
    expected_motion: bool
    lighting_condition: str
    instruction: str


SCENARIO_CATALOG: dict[str, ScenarioSpec] = {
    "EMPTY_QUIET": ScenarioSpec(
        code="EMPTY_QUIET",
        expected_room="none",
        expected_occupied=False,
        expected_motion=False,
        lighting_condition="bright",
        instruction="Step completely out of all sensor zones (e.g. balcony or front doorway corner) and stay still.",
    ),
    "LIVING_MOVING": ScenarioSpec(
        code="LIVING_MOVING",
        expected_room="livingroom",
        expected_occupied=True,
        expected_motion=True,
        lighting_condition="bright",
        instruction="Walk naturally in the Living Room in front of sensor01 and cam01.",
    ),
    "LIVING_STATIONARY": ScenarioSpec(
        code="LIVING_STATIONARY",
        expected_room="livingroom",
        expected_occupied=True,
        expected_motion=False,
        lighting_condition="bright",
        instruction="Sit still in the Living Room near sensor01 (sofa/desk) without waving.",
    ),
    "LIVING_NEAR_ROUTER": ScenarioSpec(
        code="LIVING_NEAR_ROUTER",
        expected_room="livingroom",
        expected_occupied=True,
        expected_motion=True,
        lighting_condition="bright",
        instruction="Walk near the Living Room Wi-Fi router to test corridor bleed isolation.",
    ),
    "BEDROOM_ENTER": ScenarioSpec(
        code="BEDROOM_ENTER",
        expected_room="bedroom",
        expected_occupied=True,
        expected_motion=True,
        lighting_condition="bright",
        instruction="Walk inside the Bedroom (away from Living Room PIR).",
    ),
    "BATHROOM_ENTER": ScenarioSpec(
        code="BATHROOM_ENTER",
        expected_room="bathroom",
        expected_occupied=True,
        expected_motion=True,
        lighting_condition="bright",
        instruction="Walk inside the Bathroom (dry walkway).",
    ),
    "BED_BATH_CORRIDOR": ScenarioSpec(
        code="BED_BATH_CORRIDOR",
        expected_room="bedroom_or_bathroom",
        expected_occupied=True,
        expected_motion=True,
        lighting_condition="bright",
        instruction="Walk back and forth across the Bedroom-Bathroom doorway between csi01 and csi02.",
    ),
    "DARK_ROOM_MOTION": ScenarioSpec(
        code="DARK_ROOM_MOTION",
        expected_room="livingroom",
        expected_occupied=True,
        expected_motion=True,
        lighting_condition="dark",
        instruction="Turn off / dim Living Room lights and walk in front of sensor01.",
    ),
}

DEFAULT_GUIDED_SEQUENCE = [
    "EMPTY_QUIET",
    "LIVING_MOVING",
    "LIVING_STATIONARY",
    "LIVING_NEAR_ROUTER",
    "BED_BATH_CORRIDOR",
]


@dataclasses.dataclass(frozen=True)
class GroundTruthRecord:
    label_id: str
    session_id: str
    scenario_code: str
    expected_room: str
    expected_occupied: bool
    expected_motion: bool
    lighting_condition: str
    link_topology: str
    start_ts: str
    end_ts: str
    notes: str = ""
    labeled_at: str = ""

    def to_json_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


def compute_label_id(session_id: str, scenario_code: str, start_ts: str, end_ts: str) -> str:
    """Deterministic SHA-256 primary key for idempotent ground-truth label ingestion."""
    h = hashlib.sha256()
    for part in (session_id, scenario_code, start_ts, end_ts):
        h.update(part.encode("utf-8"))
        h.update(b"\x1f")
    return h.hexdigest()


def make_label_record(
    *,
    session_id: str,
    scenario_code: str,
    start_dt: datetime.datetime,
    end_dt: datetime.datetime,
    link_topology: str = "peer_local",
    lighting_override: str | None = None,
    notes: str = "",
) -> GroundTruthRecord:
    """Build a validated GroundTruthRecord from scenario catalog + UTC timestamps."""
    code = scenario_code.strip().upper()
    if code not in SCENARIO_CATALOG:
        raise ValueError(f"Unknown scenario_code '{code}'. Valid: {', '.join(sorted(SCENARIO_CATALOG))}")
    if end_dt <= start_dt:
        raise ValueError(f"end_dt ({end_dt.isoformat()}) must be after start_dt ({start_dt.isoformat()})")

    spec = SCENARIO_CATALOG[code]
    start_iso = start_dt.astimezone(datetime.timezone.utc).isoformat(timespec="milliseconds")
    end_iso = end_dt.astimezone(datetime.timezone.utc).isoformat(timespec="milliseconds")
    labeled_iso = datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="milliseconds")
    label_id = compute_label_id(session_id, code, start_iso, end_iso)
    return GroundTruthRecord(
        label_id=label_id,
        session_id=session_id,
        scenario_code=code,
        expected_room=spec.expected_room,
        expected_occupied=spec.expected_occupied,
        expected_motion=spec.expected_motion,
        lighting_condition=(lighting_override or spec.lighting_condition).strip().lower(),
        link_topology=link_topology.strip().lower(),
        start_ts=start_iso,
        end_ts=end_iso,
        notes=notes,
        labeled_at=labeled_iso,
    )


def append_labels_jsonl(records: Iterable[GroundTruthRecord], jsonl_path: pathlib.Path = DEFAULT_LABELS_JSONL) -> int:
    """Append GroundTruthRecord entries to the local gitignored JSONL ledger."""
    jsonl_path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with jsonl_path.open("a", encoding="utf-8") as fh:
        for rec in records:
            fh.write(json.dumps(rec.to_json_dict(), separators=(",", ":")) + "\n")
            count += 1
    return count


def load_labels_jsonl(jsonl_path: pathlib.Path = DEFAULT_LABELS_JSONL) -> list[GroundTruthRecord]:
    """Read GroundTruthRecord entries from JSONL (returns empty list if file missing)."""
    if not jsonl_path.exists():
        return []
    out: list[GroundTruthRecord] = []
    with jsonl_path.open("r", encoding="utf-8") as fh:
        for line in fh:
            raw = line.strip()
            if not raw:
                continue
            obj = json.loads(raw)
            out.append(
                GroundTruthRecord(
                    label_id=str(obj["label_id"]),
                    session_id=str(obj["session_id"]),
                    scenario_code=str(obj["scenario_code"]),
                    expected_room=str(obj["expected_room"]),
                    expected_occupied=bool(obj["expected_occupied"]),
                    expected_motion=bool(obj["expected_motion"]),
                    lighting_condition=str(obj.get("lighting_condition", "unknown")),
                    link_topology=str(obj.get("link_topology", "peer_local")),
                    start_ts=str(obj["start_ts"]),
                    end_ts=str(obj["end_ts"]),
                    notes=str(obj.get("notes", "")),
                    labeled_at=str(obj.get("labeled_at", "")),
                )
            )
    return out


def upsert_labels_duckdb(
    records: Iterable[GroundTruthRecord],
    db_path: pathlib.Path = DEFAULT_DB_PATH,
) -> int:
    """Idempotently upsert ground-truth intervals into bronze.ground_truth_labels."""
    batch = list(records)
    if not batch:
        return 0
    init_schema(db_path)
    con = connect_with_retry(db_path, read_only=False)
    try:
        before = int(con.execute("SELECT COUNT(*) FROM bronze.ground_truth_labels").fetchone()[0])
        rows = [
            (
                r.label_id,
                r.session_id,
                r.scenario_code,
                r.expected_room,
                r.expected_occupied,
                r.expected_motion,
                r.lighting_condition,
                r.link_topology,
                r.start_ts,
                r.end_ts,
                r.notes,
                r.labeled_at or datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="milliseconds"),
            )
            for r in batch
        ]
        con.executemany(
            """
            INSERT INTO bronze.ground_truth_labels (
                label_id, session_id, scenario_code, expected_room,
                expected_occupied, expected_motion, lighting_condition,
                link_topology, start_ts, end_ts, notes, labeled_at
            )
            VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?,
                CAST(? AS TIMESTAMPTZ), CAST(? AS TIMESTAMPTZ),
                ?, CAST(? AS TIMESTAMPTZ)
            )
            ON CONFLICT (label_id) DO NOTHING
            """,
            rows,
        )
        after = int(con.execute("SELECT COUNT(*) FROM bronze.ground_truth_labels").fetchone()[0])
        return after - before
    finally:
        con.close()


def _speak(text: str, enabled: bool) -> None:
    if not enabled:
        return
    if platform.system() == "Darwin":
        try:
            subprocess.run(["say", text], check=False, timeout=10)
        except Exception:
            pass


def run_guided_walk_test(
    *,
    scenarios: list[str],
    session_id: str,
    link_topology: str,
    prep_s: int,
    hold_s: int,
    trim_s: float,
    speak: bool,
    jsonl_path: pathlib.Path,
    db_path: pathlib.Path,
) -> list[GroundTruthRecord]:
    """Run a hands-free countdown walk-test, recording trimmed intervals per scenario."""
    if hold_s <= int(2 * trim_s) + 2:
        raise ValueError(f"hold_s ({hold_s}) must exceed 2*trim_s + 2 ({2 * trim_s + 2})")

    print(f"\n=== TillYes Hands-Free Ground-Truth Walk-Test (session={session_id}, topology={link_topology}) ===")
    print(f"Scenarios ({len(scenarios)}): {', '.join(scenarios)}")
    print(f"Timing: {prep_s}s prep -> {hold_s}s labeled hold (auto-trimming {trim_s:.1f}s boundary jitter)\n")
    _speak(f"Starting guided walk test with {len(scenarios)} scenarios.", speak)

    recorded: list[GroundTruthRecord] = []
    for idx, code in enumerate(scenarios, start=1):
        spec = SCENARIO_CATALOG[code]
        print(f"[{idx}/{len(scenarios)}] NEXT: {spec.code} (expected_room={spec.expected_room})")
        print(f"      {spec.instruction}")
        _speak(f"Next scenario: {spec.code.replace('_', ' ').lower()}. {spec.instruction}", speak)

        for rem in range(prep_s, 0, -1):
            if rem in (5, 3, 2, 1):
                print(f"      Starting in {rem}s...", flush=True)
                if rem <= 3:
                    _speak(str(rem), speak)
            time.sleep(1.0)

        print(f"  >>> RECORDING {spec.code} for {hold_s}s — GO!", flush=True)
        _speak("Go!", speak)
        t_start = datetime.datetime.now(datetime.timezone.utc)

        for elapsed in range(1, hold_s + 1):
            time.sleep(1.0)
            if elapsed % 5 == 0 and elapsed < hold_s:
                print(f"      ... {elapsed}/{hold_s}s", flush=True)

        t_end = datetime.datetime.now(datetime.timezone.utc)
        print(f"  <<< DONE {spec.code}\n", flush=True)
        _speak("Done.", speak)

        trimmed_start = t_start + datetime.timedelta(seconds=trim_s)
        trimmed_end = t_end - datetime.timedelta(seconds=trim_s)
        rec = make_label_record(
            session_id=session_id,
            scenario_code=spec.code,
            start_dt=trimmed_start,
            end_dt=trimmed_end,
            link_topology=link_topology,
            notes=f"guided_walk_test prep={prep_s}s hold={hold_s}s trim={trim_s}s",
        )
        recorded.append(rec)
        append_labels_jsonl([rec], jsonl_path)
        upsert_labels_duckdb([rec], db_path)

    print("Waiting 4 s for bronze_ingestor.py to flush trailing live MQTT packets...", flush=True)
    time.sleep(4.0)
    rebuild_medallion(db_path)
    _speak("Walk test complete! Evaluation summary is ready.", speak)
    return recorded


def run_interactive_labeling(
    *,
    session_id: str,
    link_topology: str,
    jsonl_path: pathlib.Path,
    db_path: pathlib.Path,
) -> list[GroundTruthRecord]:
    """Interactive Enter-to-start / Enter-to-stop scenario labeling."""
    print(f"\n=== Interactive Ground-Truth Labeling (session={session_id}, topology={link_topology}) ===")
    print("Valid scenarios:", ", ".join(SCENARIO_CATALOG.keys()))
    print("Type a scenario code (or 'q' to quit & evaluate).\n")
    recorded: list[GroundTruthRecord] = []

    while True:
        choice = input("Scenario code (or q): ").strip().upper()
        if choice in ("Q", "QUIT", "EXIT", ""):
            break
        if choice not in SCENARIO_CATALOG:
            print(f"  Unknown scenario '{choice}'. Choose one of: {', '.join(SCENARIO_CATALOG.keys())}")
            continue
        spec = SCENARIO_CATALOG[choice]
        print(f"  -> {spec.instruction}")
        input("  Press ENTER when in position to START recording...")
        t_start = datetime.datetime.now(datetime.timezone.utc)
        input(f"  RECORDING {choice} (started {t_start.strftime('%H:%M:%S UTC')}). Press ENTER to STOP...")
        t_end = datetime.datetime.now(datetime.timezone.utc)
        if (t_end - t_start).total_seconds() < 2.0:
            print("  Interval too short (< 2 s); skipped.")
            continue
        note = input("  Optional note (Enter to skip): ").strip()
        rec = make_label_record(
            session_id=session_id,
            scenario_code=choice,
            start_dt=t_start,
            end_dt=t_end,
            link_topology=link_topology,
            notes=note or "interactive",
        )
        recorded.append(rec)
        append_labels_jsonl([rec], jsonl_path)
        upsert_labels_duckdb([rec], db_path)
        print(f"  Saved {choice} ({(t_end - t_start).total_seconds():.1f} s)\n")

    if recorded:
        rebuild_medallion(db_path)
    return recorded


def _fmt_pct(val: Any) -> str:
    return "   n/a" if val is None else f"{float(val):5.1f}%"


def print_eval_report(db_path: pathlib.Path = DEFAULT_DB_PATH) -> None:
    """Print honest precision / recall / F1 / false-alarm / room-accuracy tables from Gold."""
    con = connect_with_retry(db_path, read_only=True)
    try:
        n_labels = int(con.execute("SELECT COUNT(*) FROM bronze.ground_truth_labels").fetchone()[0])
        sessions = con.execute(
            """
            SELECT session_id, link_topology, COUNT(*) AS intervals,
                   ROUND(SUM(EXTRACT(EPOCH FROM (end_ts - start_ts))), 1) AS total_s
            FROM bronze.ground_truth_labels
            GROUP BY 1, 2
            ORDER BY 1
            """
        ).fetchall()

        print(f"\n=== TillYes Phase 6 Ground-Truth Evaluation Report ({db_path.name}) ===")
        if n_labels == 0:
            print("No labeled walk-test intervals found in bronze.ground_truth_labels yet.")
            print("Run a guided walk-test first:")
            print("  .venv/bin/python data_pipeline/label_session.py --guided --speak --topology peer_local")
            return

        print(f"Labeled intervals: {n_labels} across {len(sessions)} session(s):")
        for sid, topo, cnt, dur in sessions:
            print(f"  - {sid} ({topo}): {cnt} intervals ({dur} s)")

        summary_rows = con.execute(
            """
            SELECT
                eval_slice, strategy, labeled_seconds, occupied_gt_seconds, empty_gt_seconds,
                tp, fp, fn, tn, precision_pct, recall_pct, f1_pct,
                false_alarm_rate_pct, room_accuracy_pct, multi_room_conflict_seconds
            FROM gold.fusion_eval_summary
            ORDER BY CASE WHEN eval_slice = 'all_labeled_sessions' THEN 0 ELSE 1 END, eval_slice, strategy
            """
        ).fetchall()

        if not summary_rows:
            print("\nLabels exist, but 0 seconds overlapped gold.fused_home_timeline (check bronze_ingestor / timestamps).")
            return

        current_slice = None
        for r in summary_rows:
            (
                slc, strat, n_sec, occ_s, emp_s,
                tp, fp, fn, tn, prec, rec, f1, fpr, room_acc, conf_s
            ) = r
            if slc != current_slice:
                current_slice = slc
                print(f"\n--- Slice: {slc} (labeled={n_sec}s | occupied={occ_s}s | empty={emp_s}s) ---")
                print(
                    f"{'Strategy':<21} {'TP':>4} {'FP':>4} {'FN':>4} {'TN':>4} "
                    f"{'Prec':>7} {'Recall':>7} {'F1':>7} {'FPR':>7} {'RoomAcc':>8} {'Conf':>5}"
                )
                print("-" * 89)
            print(
                f"{strat:<21} {tp:>4} {fp:>4} {fn:>4} {tn:>4} "
                f"{_fmt_pct(prec):>7} {_fmt_pct(rec):>7} {_fmt_pct(f1):>7} "
                f"{_fmt_pct(fpr):>7} {_fmt_pct(room_acc):>8} {conf_s:>5}"
            )

        scen_rows = con.execute(
            """
            SELECT scenario_code, expected_room, expected_occupied, strategy,
                   labeled_seconds, active_rate_pct, scenario_correct_pct
            FROM gold.fusion_eval_by_scenario
            ORDER BY scenario_code, strategy
            """
        ).fetchall()
        if scen_rows:
            print("\n--- Per-Scenario Correctness (Single Modalities vs. Fused Baseline) ---")
            by_scen: dict[tuple[str, str, bool, int], dict[str, Any]] = {}
            for code, room, occ, strat, n_sec, _act, corr in scen_rows:
                by_scen.setdefault((code, room, bool(occ), int(n_sec)), {})[strat] = corr
            cols = ["pir_only", "ultrasonic_only", "vision_only", "csi_only_unfused", "naive_unfused_all", "fused_rule_baseline"]
            hdr = f"{'Scenario':<20} {'N(s)':>4} " + " ".join(f"{c[:10]:>10}" for c in cols)
            print(hdr)
            print("-" * len(hdr))
            for (code, _room, _occ, n_sec), m in by_scen.items():
                vals = " ".join(f"{_fmt_pct(m.get(c)):>10}" for c in cols)
                print(f"{code:<20} {n_sec:>4} {vals}")
    finally:
        con.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="TillYes Phase 6 Ground-Truth Scenario Labeler & Evaluator")
    parser.add_argument("--db", type=pathlib.Path, default=DEFAULT_DB_PATH, help="DuckDB path")
    parser.add_argument("--jsonl", type=pathlib.Path, default=DEFAULT_LABELS_JSONL, help="Local JSONL label ledger")
    parser.add_argument("--list-scenarios", action="store_true", help="Print available scenario codes and exit")
    parser.add_argument("--guided", action="store_true", help="Run hands-free countdown guided walk-test")
    parser.add_argument("--interactive", action="store_true", help="Run manual Enter-to-start/stop labeling")
    parser.add_argument("--load-jsonl", action="store_true", help="Reload JSONL labels into DuckDB and rebuild Gold")
    parser.add_argument("--eval", action="store_true", help="Print honest evaluation tables from DuckDB Gold")
    parser.add_argument("--speak", action="store_true", help="Use macOS voice prompts during --guided walk-test")
    parser.add_argument(
        "--scenarios",
        default=",".join(DEFAULT_GUIDED_SEQUENCE),
        help="Comma-separated scenario codes for --guided",
    )
    parser.add_argument(
        "--topology",
        default="peer_local",
        choices=["peer_local", "router_anchored", "mixed"],
        help="Active CSI link topology during labeling (default: peer_local)",
    )
    parser.add_argument("--session-id", default="", help="Optional session ID (default: walk_YYYYMMDD_HHMMSS)")
    parser.add_argument("--prep-s", type=int, default=8, help="Prep countdown seconds per guided scenario (default: 8)")
    parser.add_argument("--hold-s", type=int, default=20, help="Hold seconds per guided scenario (default: 20)")
    parser.add_argument("--trim-s", type=float, default=1.0, help="Boundary trim seconds on each side (default: 1.0)")
    args = parser.parse_args()

    if args.list_scenarios:
        print("Available Ground-Truth Walk-Test Scenarios:")
        for code, spec in SCENARIO_CATALOG.items():
            print(f"  {code:<20} room={spec.expected_room:<20} occ={str(spec.expected_occupied):<5} light={spec.lighting_condition:<6} | {spec.instruction}")
        return

    session_id = args.session_id.strip() or datetime.datetime.now().astimezone().strftime("walk_%Y%m%d_%H%M%S")

    if args.load_jsonl:
        recs = load_labels_jsonl(args.jsonl)
        inserted = upsert_labels_duckdb(recs, args.db)
        rebuild_medallion(args.db)
        print(f"Loaded {len(recs)} records from {args.jsonl} ({inserted} newly inserted) and rebuilt Gold.")

    if args.guided:
        seq = [s.strip().upper() for s in args.scenarios.split(",") if s.strip()]
        for code in seq:
            if code not in SCENARIO_CATALOG:
                sys.exit(f"Unknown scenario '{code}'. Use --list-scenarios to inspect valid codes.")
        run_guided_walk_test(
            scenarios=seq,
            session_id=session_id,
            link_topology=args.topology,
            prep_s=args.prep_s,
            hold_s=args.hold_s,
            trim_s=args.trim_s,
            speak=args.speak,
            jsonl_path=args.jsonl,
            db_path=args.db,
        )
        print_eval_report(args.db)
        return

    if args.interactive:
        run_interactive_labeling(
            session_id=session_id,
            link_topology=args.topology,
            jsonl_path=args.jsonl,
            db_path=args.db,
        )
        print_eval_report(args.db)
        return

    if args.eval or args.load_jsonl:
        print_eval_report(args.db)
        return

    parser.print_help()


if __name__ == "__main__":
    main()
