#!/usr/bin/env python3
"""TillYes Home Guardian — Phase 2 Live MQTT Activity Monitor Server (Stdlib Only).

Subscribes to the local Mosquitto broker via `mosquitto_sub` and streams live
ESP32-S3 telemetry, sensor events, Wi-Fi RSSI, and LWT online/offline status to
a browser dashboard at http://127.0.0.1:8766/ via Server-Sent Events (/stream).

Usage:
  python3 dashboard/mqtt_monitor_server.py
  python3 dashboard/mqtt_monitor_server.py --broker 192.168.0.24 --log mqtt_session01.jsonl
"""

from __future__ import annotations

import argparse
import datetime
import http.server
import json
import pathlib
import queue
import socketserver
import subprocess
import sys
import threading

DEFAULT_HTML_PATH = pathlib.Path(__file__).resolve().parent / "mqtt_monitor.html"


class Broadcaster:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._clients: list[queue.Queue[str]] = []
        self._history: list[str] = []
        self._last_status: str | None = None

    def subscribe(self) -> queue.Queue[str]:
        q: queue.Queue[str] = queue.Queue(maxsize=256)
        with self._lock:
            if self._last_status is not None:
                q.put_nowait(self._last_status)
            for item in self._history[-60:]:
                q.put_nowait(item)
            self._clients.append(q)
        return q

    def unsubscribe(self, q: queue.Queue[str]) -> None:
        with self._lock:
            if q in self._clients:
                self._clients.remove(q)

    def publish(self, envelope_json: str, is_status: bool = False) -> None:
        with self._lock:
            if is_status:
                self._last_status = envelope_json
            else:
                self._history.append(envelope_json)
                if len(self._history) > 120:
                    self._history = self._history[-120:]
            dead: list[queue.Queue[str]] = []
            for q in self._clients:
                try:
                    q.put_nowait(envelope_json)
                except queue.Full:
                    dead.append(q)
            for q in dead:
                self._clients.remove(q)


def make_handler(html_bytes: bytes, broadcaster: Broadcaster):
    class MqttMonitorHandler(http.server.BaseHTTPRequestHandler):
        def log_message(self, format: str, *args) -> None:  # noqa: A002
            return

        def do_GET(self) -> None:
            if self.path in ("/", "/index.html"):
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(html_bytes)))
                self.end_headers()
                self.wfile.write(html_bytes)
                return

            if self.path == "/stream":
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("Connection", "keep-alive")
                self.end_headers()

                q = broadcaster.subscribe()
                try:
                    while True:
                        try:
                            data = q.get(timeout=15)
                            self.wfile.write(f"data: {data}\n\n".encode("utf-8"))
                            self.wfile.flush()
                        except queue.Empty:
                            self.wfile.write(b": keepalive\n\n")
                            self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError):
                    pass
                finally:
                    broadcaster.unsubscribe(q)
                return

            self.send_error(404, "Not Found")

    return MqttMonitorHandler


class ThreadedHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def pump_mqtt(stream, broadcaster: Broadcaster, log_path: pathlib.Path | None) -> None:
    log_file = log_path.open("a", encoding="utf-8") if log_path else None
    try:
        for raw_line in stream:
            line = raw_line.rstrip("\r\n")
            if not line or " " not in line:
                continue
            topic, payload_str = line.split(" ", 1)
            try:
                payload = json.loads(payload_str)
            except json.JSONDecodeError:
                payload = {"raw": payload_str}

            envelope = {
                "topic": topic,
                "received_at": datetime.datetime.now().astimezone().isoformat(timespec="milliseconds"),
                "payload": payload,
            }
            encoded = json.dumps(envelope, separators=(",", ":"))
            broadcaster.publish(encoded, is_status=topic.endswith("/status"))

            if log_file:
                log_file.write(encoded + "\n")
                log_file.flush()
    finally:
        if log_file:
            log_file.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="TillYes Phase 2 Live MQTT Activity Monitor")
    parser.add_argument("--broker", default="192.168.0.24", help="Mosquitto broker host (default: 192.168.0.24)")
    parser.add_argument("--mqtt-port", type=int, default=1883, help="Mosquitto broker port (default: 1883)")
    parser.add_argument("--topic", default="home/livingroom/sensor01/#", help="MQTT topic filter")
    parser.add_argument("--host", default="127.0.0.1", help="HTTP bind host (default: 127.0.0.1)")
    parser.add_argument("--http-port", type=int, default=8766, help="Dashboard HTTP port (default: 8766)")
    parser.add_argument("--html", type=pathlib.Path, default=DEFAULT_HTML_PATH, help="Dashboard HTML path")
    parser.add_argument("--log", type=pathlib.Path, help="Optional JSONL file to record real MQTT packets")
    args = parser.parse_args()

    if not args.html.exists():
        sys.exit(f"Dashboard HTML not found: {args.html}")

    html_bytes = args.html.read_bytes()
    broadcaster = Broadcaster()

    cmd = [
        "mosquitto_sub",
        "-h", args.broker,
        "-p", str(args.mqtt_port),
        "-t", args.topic,
        "-v",
    ]
    print(f"Subscribing to MQTT: {' '.join(cmd)}", flush=True)
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
        bufsize=1,
    )

    t = threading.Thread(target=pump_mqtt, args=(proc.stdout, broadcaster, args.log), daemon=True)
    t.start()

    server = ThreadedHTTPServer((args.host, args.http_port), make_handler(html_bytes, broadcaster))
    print(f"TillYes Live MQTT Dashboard running at http://{args.host}:{args.http_port}/", flush=True)
    if args.log:
        print(f"Recording real MQTT JSONL to {args.log}", flush=True)

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopping MQTT dashboard...", flush=True)
    finally:
        server.shutdown()
        if proc.poll() is None:
            proc.terminate()


if __name__ == "__main__":
    main()
