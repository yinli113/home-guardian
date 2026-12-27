#!/usr/bin/env python3
"""
TillYes Home Guardian — Lesson 5 Live Multisensor Monitor Server (Stdlib Only)

Streams real ESP32-S3 Serial JSON telemetry from `05_multisensor.ino` to a live
browser dashboard at http://127.0.0.1:8765/ using Server-Sent Events (/stream).

Usage (no extra pip packages required):
  1) Direct via arduino-cli:
       python3 lesson5_monitor_server.py --port /dev/cu.usbmodemXXXX
  2) Piped from stdin:
       arduino-cli monitor -p /dev/cu.usbmodemXXXX -c baudrate=115200 | python3 lesson5_monitor_server.py
  3) Optional JSONL recording of real hardware packets:
       python3 lesson5_monitor_server.py --port /dev/cu.usbmodemXXXX --log session01.jsonl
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

DEFAULT_HTML_PATH = pathlib.Path(__file__).resolve().parent / "lesson5_monitor.html"

STANDALONE_THEME_CSS = """<style>
:root {
  --background: #0b1120;
  --card: #111827;
  --card-border: #1f2937;
  --border: #334155;
  --foreground: #f1f5f9;
  --muted-foreground: #94a3b8;
  --primary: #3b82f6;
  --primary-foreground: #ffffff;
}
</style>
"""


class Broadcaster:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._clients: list[queue.Queue[str]] = []
        self._history: list[str] = []

    def subscribe(self) -> queue.Queue[str]:
        q: queue.Queue[str] = queue.Queue(maxsize=256)
        with self._lock:
            for line in self._history[-40:]:
                q.put_nowait(line)
            self._clients.append(q)
        return q

    def unsubscribe(self, q: queue.Queue[str]) -> None:
        with self._lock:
            if q in self._clients:
                self._clients.remove(q)

    def publish(self, line: str) -> None:
        clean = line.rstrip("\r\n")
        if not clean:
            return
        with self._lock:
            self._history.append(clean)
            if len(self._history) > 120:
                self._history = self._history[-120:]
            dead: list[queue.Queue[str]] = []
            for q in self._clients:
                try:
                    q.put_nowait(clean)
                except queue.Full:
                    dead.append(q)
            for q in dead:
                self._clients.remove(q)


def make_handler(html_bytes: bytes, broadcaster: Broadcaster):
    class MonitorHandler(http.server.BaseHTTPRequestHandler):
        def log_message(self, format: str, *args) -> None:  # noqa: A002
            return  # Keep terminal clean for serial output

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
                self.send_header("Access-Control-Allow-Origin", "*")
                self.end_headers()

                q = broadcaster.subscribe()
                try:
                    while True:
                        try:
                            line = q.get(timeout=15)
                            self.wfile.write(f"data: {line}\n\n".encode("utf-8"))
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

    return MonitorHandler


class ThreadedHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def pump_lines(stream, broadcaster: Broadcaster, log_path: pathlib.Path | None) -> None:
    log_file = log_path.open("a", encoding="utf-8") if log_path else None
    try:
        for raw_line in stream:
            line = raw_line.rstrip("\r\n")
            if not line:
                continue
            out_line = line
            is_valid_json = False
            if line.startswith("{"):
                try:
                    obj = json.loads(line)
                    if isinstance(obj, dict):
                        obj["received_at"] = datetime.datetime.now().astimezone().isoformat(timespec="milliseconds")
                        out_line = json.dumps(obj, separators=(",", ":"))
                        is_valid_json = True
                except json.JSONDecodeError:
                    pass
            print(out_line, flush=True)
            broadcaster.publish(out_line)
            if log_file and is_valid_json:
                log_file.write(out_line + "\n")
                log_file.flush()
    finally:
        if log_file:
            log_file.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="TillYes Lesson 5 Live Multisensor Monitor Server")
    parser.add_argument("--host", default="127.0.0.1", help="Bind host (default: 127.0.0.1)")
    parser.add_argument("--port", dest="serial_port", help="ESP32-S3 serial port (e.g. /dev/cu.usbmodemXXXX)")
    parser.add_argument("--baud", type=int, default=115200, help="Serial baud rate (default: 115200)")
    parser.add_argument("--http-port", type=int, default=8765, help="Dashboard HTTP port (default: 8765)")
    parser.add_argument("--html", type=pathlib.Path, default=DEFAULT_HTML_PATH, help="Path to lesson5_monitor.html")
    parser.add_argument("--log", type=pathlib.Path, help="Optional JSONL file to record real sensor packets")
    args = parser.parse_args()

    if not args.html.exists():
        sys.exit(f"Dashboard HTML not found at: {args.html}")

    html_text = args.html.read_text(encoding="utf-8")
    html_text = html_text.replace("</head>", STANDALONE_THEME_CSS + "</head>", 1)
    html_bytes = html_text.encode("utf-8")

    broadcaster = Broadcaster()
    proc: subprocess.Popen[str] | None = None

    if args.serial_port:
        cmd = ["arduino-cli", "monitor", "-p", args.serial_port, "-c", f"baudrate={args.baud}"]
        print(f"Starting serial reader: {' '.join(cmd)}", flush=True)
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
            bufsize=1,
        )
        t = threading.Thread(target=pump_lines, args=(proc.stdout, broadcaster, args.log), daemon=True)
        t.start()
    elif not sys.stdin.isatty():
        print("Reading serial lines from stdin...", flush=True)
        if hasattr(sys.stdin, "reconfigure"):
            sys.stdin.reconfigure(encoding="utf-8", errors="replace")
        t = threading.Thread(target=pump_lines, args=(sys.stdin, broadcaster, args.log), daemon=True)
        t.start()
    else:
        print("Warning: No --port provided and stdin is a TTY. Server started in idle mode.", flush=True)
        print("Tip: Run with --port /dev/cu.usbmodemXXXX or pipe `arduino-cli monitor` into stdin.", flush=True)

    server = ThreadedHTTPServer((args.host, args.http_port), make_handler(html_bytes, broadcaster))
    print(f"TillYes Lesson 5 Monitor running at http://{args.host}:{args.http_port}/", flush=True)
    if args.log:
        print(f"Recording real JSON packets to {args.log}", flush=True)

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down monitor server...", flush=True)
    finally:
        server.shutdown()
        if proc and proc.poll() is None:
            proc.terminate()


if __name__ == "__main__":
    main()
