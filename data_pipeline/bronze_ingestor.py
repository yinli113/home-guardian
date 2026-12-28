#!/usr/bin/env python3
"""TillYes Home Guardian — Phase 3 MQTT-to-DuckDB Bronze Ingestor (Local-First).

Supports two modes:
  1. Idempotent JSONL backfill (e.g. recorded Phase 2 mqtt_session_*.jsonl files)
  2. Live MQTT subscriber to local Mosquitto broker (home/#) with short-lived
     batched DuckDB commits so Streamlit can read concurrently without lock errors.

Usage:
  # Backfill a recorded JSONL session and rebuild Silver + Gold:
  .venv/bin/python data_pipeline/bronze_ingestor.py --backfill /path/to/session.jsonl --rebuild

  # Run live MQTT -> DuckDB Bronze ingestor (flushes every 3 s, rebuilds Silver/Gold every 15 s):
  .venv/bin/python data_pipeline/bronze_ingestor.py --live --broker 192.168.0.24 --topic 'home/#'
"""

from __future__ import annotations

import argparse
import datetime
import hashlib
import json
import pathlib
import queue
import signal
import sys
import threading
import time
from typing import Iterable

import paho.mqtt.client as mqtt

if __package__ in (None, ""):
    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

from data_pipeline.build_medallion import (
    DEFAULT_DB_PATH,
    connect_with_retry,
    init_schema,
    rebuild_medallion,
)

BronzeRow = tuple[str, str, str, str, str]


def compute_ingest_id(topic: str, received_at_iso: str, payload_json: str) -> str:
    """Deterministic SHA-256 primary key for idempotent Bronze inserts."""
    h = hashlib.sha256()
    h.update(topic.encode("utf-8"))
    h.update(b"\x1f")
    h.update(received_at_iso.encode("utf-8"))
    h.update(b"\x1f")
    h.update(payload_json.encode("utf-8"))
    return h.hexdigest()


def parse_jsonl_envelope(line: str, ingestion_source: str) -> BronzeRow | None:
    """Parse one line from mqtt_monitor_server.py JSONL into a Bronze tuple."""
    text = line.strip()
    if not text:
        return None
    envelope = json.loads(text)
    topic = str(envelope.get("topic", "home/unknown/unknown/unknown"))
    received_at = str(
        envelope.get("received_at")
        or datetime.datetime.now().astimezone().isoformat(timespec="milliseconds")
    )
    payload = envelope.get("payload")
    if isinstance(payload, str):
        payload_json = payload
    else:
        payload_json = json.dumps(payload, separators=(",", ":"), sort_keys=False)

    ingest_id = compute_ingest_id(topic, received_at, payload_json)
    return (ingest_id, received_at, topic, payload_json, ingestion_source)


def insert_bronze_batch(db_path: pathlib.Path, rows: Iterable[BronzeRow]) -> int:
    """Insert a batch of raw MQTT rows into bronze.mqtt_raw, skipping existing ingest_ids."""
    batch = list(rows)
    if not batch:
        return 0

    con = connect_with_retry(db_path, read_only=False)
    try:
        before = int(con.execute("SELECT COUNT(*) FROM bronze.mqtt_raw").fetchone()[0])
        con.executemany(
            """
            INSERT INTO bronze.mqtt_raw (
                ingest_id, received_at, topic, payload_json, ingestion_source
            )
            VALUES (?, CAST(? AS TIMESTAMPTZ), ?, ?, ?)
            ON CONFLICT (ingest_id) DO NOTHING
            """,
            batch,
        )
        after = int(con.execute("SELECT COUNT(*) FROM bronze.mqtt_raw").fetchone()[0])
        return after - before
    finally:
        con.close()


def backfill_jsonl(
    db_path: pathlib.Path,
    jsonl_path: pathlib.Path,
    *,
    source_label: str | None = None,
    chunk_size: int = 1000,
) -> tuple[int, int]:
    """Idempotently load a JSONL MQTT capture into bronze.mqtt_raw.

    Returns (lines_read, newly_inserted).
    """
    init_schema(db_path)
    label = source_label or f"jsonl_backfill:{jsonl_path.name}"
    lines_read = 0
    inserted_total = 0
    chunk: list[BronzeRow] = []

    with jsonl_path.open("r", encoding="utf-8") as fh:
        for raw_line in fh:
            row = parse_jsonl_envelope(raw_line, label)
            if row is None:
                continue
            lines_read += 1
            chunk.append(row)
            if len(chunk) >= chunk_size:
                inserted_total += insert_bronze_batch(db_path, chunk)
                chunk.clear()

    if chunk:
        inserted_total += insert_bronze_batch(db_path, chunk)

    return lines_read, inserted_total


def run_live_ingestor(
    db_path: pathlib.Path,
    broker: str,
    port: int,
    topic: str,
    flush_interval_s: float = 3.0,
    rebuild_interval_s: float = 15.0,
    spool_jsonl: pathlib.Path | None = None,
) -> None:
    """Subscribe to local Mosquitto MQTT and commit batches to DuckDB Bronze cleanly."""
    init_schema(db_path)
    msg_queue: queue.Queue[BronzeRow] = queue.Queue(maxsize=10000)
    stop_event = threading.Event()
    spool_lock = threading.Lock()

    if spool_jsonl is not None:
        spool_jsonl.parent.mkdir(parents=True, exist_ok=True)

    def handle_sig(_signum: int, _frame: object) -> None:
        stop_event.set()

    signal.signal(signal.SIGINT, handle_sig)
    signal.signal(signal.SIGTERM, handle_sig)

    def on_connect(
        client: mqtt.Client,
        _userdata: object,
        _flags: mqtt.ConnectFlags,
        reason_code: mqtt.ReasonCode,
        _properties: mqtt.Properties | None,
    ) -> None:
        if reason_code == 0:
            print(f"[MQTT] Connected to {broker}:{port} -> subscribing to '{topic}'", flush=True)
            client.subscribe(topic, qos=0)
        else:
            print(f"[MQTT] Connect failed: reason_code={reason_code}", flush=True)

    def on_disconnect(
        _client: mqtt.Client,
        _userdata: object,
        _flags: mqtt.DisconnectFlags,
        reason_code: mqtt.ReasonCode,
        _properties: mqtt.Properties | None,
    ) -> None:
        if not stop_event.is_set():
            print(f"[MQTT] Disconnected (rc={reason_code}); auto-reconnecting...", flush=True)

    def on_message(_client: mqtt.Client, _userdata: object, msg: mqtt.MQTTMessage) -> None:
        received_at = datetime.datetime.now().astimezone().isoformat(timespec="milliseconds")
        payload_text = msg.payload.decode("utf-8", errors="replace")
        ingest_id = compute_ingest_id(msg.topic, received_at, payload_text)
        row: BronzeRow = (ingest_id, received_at, msg.topic, payload_text, "live_mqtt")
        try:
            msg_queue.put_nowait(row)
        except queue.Full:
            print("[WARN] In-memory MQTT queue full; dropping oldest packet", flush=True)

        if spool_jsonl is not None:
            try:
                parsed = json.loads(payload_text)
            except json.JSONDecodeError:
                parsed = {"raw": payload_text}
            env = {"topic": msg.topic, "received_at": received_at, "payload": parsed}
            with spool_lock:
                with spool_jsonl.open("a", encoding="utf-8") as sf:
                    sf.write(json.dumps(env, separators=(",", ":")) + "\n")

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id="tillyes-phase3-bronze-ingestor",
    )
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message
    client.reconnect_delay_set(min_delay=1, max_delay=15)

    print(f"[BRONZE] Starting live MQTT ingestor -> {db_path}", flush=True)
    client.connect(broker, port, keepalive=30)
    client.loop_start()

    last_rebuild = time.monotonic()
    pending_since_rebuild = 0
    total_inserted = 0

    try:
        while not stop_event.is_set():
            stop_event.wait(flush_interval_s)
            batch: list[BronzeRow] = []
            while True:
                try:
                    batch.append(msg_queue.get_nowait())
                except queue.Empty:
                    break

            if batch:
                inserted = insert_bronze_batch(db_path, batch)
                total_inserted += inserted
                pending_since_rebuild += inserted
                print(
                    f"[BRONZE] Flushed {inserted}/{len(batch)} new rows "
                    f"(session_total={total_inserted})",
                    flush=True,
                )

            now = time.monotonic()
            if (
                rebuild_interval_s > 0
                and pending_since_rebuild > 0
                and (now - last_rebuild) >= rebuild_interval_s
            ):
                counts = rebuild_medallion(db_path)
                pending_since_rebuild = 0
                last_rebuild = now
                print(
                    f"[MEDALLION] Rebuilt Silver/Gold -> "
                    f"bronze={counts['bronze.mqtt_raw']} "
                    f"silver={counts['silver.sensor_readings']} "
                    f"sessions={counts['gold.occupancy_sessions']} "
                    f"transitions={counts['gold.zone_transitions']}",
                    flush=True,
                )
    finally:
        client.loop_stop()
        client.disconnect()
        # Final flush before exit
        tail: list[BronzeRow] = []
        while True:
            try:
                tail.append(msg_queue.get_nowait())
            except queue.Empty:
                break
        if tail:
            inserted = insert_bronze_batch(db_path, tail)
            total_inserted += inserted
            pending_since_rebuild += inserted
            print(f"[BRONZE] Final flush: {inserted} rows (session_total={total_inserted})", flush=True)
        if pending_since_rebuild > 0:
            rebuild_medallion(db_path)
            print("[MEDALLION] Final Silver/Gold rebuild complete.", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="TillYes Phase 3 MQTT-to-DuckDB Bronze Ingestor")
    parser.add_argument(
        "--db",
        type=pathlib.Path,
        default=DEFAULT_DB_PATH,
        help=f"Path to DuckDB file (default: {DEFAULT_DB_PATH})",
    )
    parser.add_argument(
        "--backfill",
        type=pathlib.Path,
        help="Path to recorded MQTT JSONL file to import idempotently into bronze.mqtt_raw",
    )
    parser.add_argument(
        "--live",
        action="store_true",
        help="Run continuous live MQTT-to-DuckDB Bronze ingestion",
    )
    parser.add_argument(
        "--rebuild",
        action="store_true",
        help="Rebuild Silver & Gold layers immediately after --backfill",
    )
    parser.add_argument("--broker", default="192.168.0.24", help="MQTT broker host (default: 192.168.0.24)")
    parser.add_argument("--port", type=int, default=1883, help="MQTT broker port (default: 1883)")
    parser.add_argument("--topic", default="home/#", help="MQTT subscription filter (default: home/#)")
    parser.add_argument(
        "--flush-seconds",
        type=float,
        default=3.0,
        help="DuckDB batch commit cadence in live mode (default: 3.0 s)",
    )
    parser.add_argument(
        "--rebuild-seconds",
        type=float,
        default=15.0,
        help="Silver/Gold auto-rebuild cadence in live mode (0 to disable; default: 15.0 s)",
    )
    parser.add_argument(
        "--spool-jsonl",
        type=pathlib.Path,
        help="Optional local JSONL archive file in live mode (e.g. database/bronze/live_mqtt.jsonl)",
    )
    args = parser.parse_args()

    if not args.backfill and not args.live:
        parser.error("Specify --backfill <jsonl_path> and/or --live")

    if args.backfill:
        if not args.backfill.exists():
            sys.exit(f"Backfill file not found: {args.backfill}")
        read_n, inserted_n = backfill_jsonl(args.db, args.backfill)
        print(
            f"[BACKFILL] {args.backfill.name}: read={read_n}, newly_inserted={inserted_n}, "
            f"duplicates_skipped={read_n - inserted_n}",
            flush=True,
        )
        if args.rebuild or not args.live:
            counts = rebuild_medallion(args.db)
            print(
                f"[MEDALLION] Built Silver/Gold -> "
                f"bronze={counts['bronze.mqtt_raw']} "
                f"silver={counts['silver.sensor_readings']} "
                f"sessions={counts['gold.occupancy_sessions']} "
                f"transitions={counts['gold.zone_transitions']}",
                flush=True,
            )

    if args.live:
        run_live_ingestor(
            db_path=args.db,
            broker=args.broker,
            port=args.port,
            topic=args.topic,
            flush_interval_s=args.flush_seconds,
            rebuild_interval_s=args.rebuild_seconds,
            spool_jsonl=args.spool_jsonl,
        )


if __name__ == "__main__":
    main()
