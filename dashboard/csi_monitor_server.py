#!/usr/bin/env python3
"""TillYes Home Guardian — Live ESP32-S3 Wi-Fi CSI Monitor & 30 Hz UDP Probe Server (Stdlib Only).

Reads real 52-subcarrier LLTF CSI JSON frames from `08_wifi_csi_probe.ino` over USB Serial
(115200 8N1, DTR=off, RTS=off), sends a steady 30 Hz UDP probe stream to the ESP32-S3 so the
router transmits continuous 802.11 frames, and serves a live CSI Spectrum + Waterfall + Motion
dashboard at http://127.0.0.1:8768/ via Server-Sent Events (/stream).
"""

from __future__ import annotations

import argparse
import datetime
import fcntl
import http.server
import json
import os
import pathlib
import queue
import re
import select
import socket
import socketserver
import struct
import sys
import termios
import threading
import time
import tty

DEFAULT_PORT = "/dev/cu.usbmodem5D610967321"
DEFAULT_HTML_PATH = pathlib.Path(__file__).resolve().parent / "csi_monitor.html"
RE_IP = re.compile(r"ip=(\d+\.\d+\.\d+\.\d+)")


class Broadcaster:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._clients: list[queue.Queue[str]] = []
        self._history: list[str] = []

    def subscribe(self) -> queue.Queue[str]:
        q: queue.Queue[str] = queue.Queue(maxsize=256)
        with self._lock:
            for item in self._history[-60:]:
                q.put_nowait(item)
            self._clients.append(q)
        return q

    def unsubscribe(self, q: queue.Queue[str]) -> None:
        with self._lock:
            if q in self._clients:
                self._clients.remove(q)

    def publish(self, line: str) -> None:
        with self._lock:
            self._history.append(line)
            if len(self._history) > 120:
                self._history = self._history[-120:]
            dead: list[queue.Queue[str]] = []
            for q in self._clients:
                try:
                    q.put_nowait(line)
                except queue.Full:
                    dead.append(q)
            for q in dead:
                self._clients.remove(q)


class SharedTarget:
    def __init__(self, initial_ip: str | None) -> None:
        self._lock = threading.Lock()
        self.ip: str | None = initial_ip

    def set_ip(self, ip: str) -> None:
        if ip and ip != "0.0.0.0":
            with self._lock:
                self.ip = ip

    def get_ip(self) -> str | None:
        with self._lock:
            return self.ip


def open_serial_port(port: str) -> int:
    fd = os.open(port, os.O_RDWR | os.O_NOCTTY | os.O_NONBLOCK)
    try:
        tty.setraw(fd)
        attrs = termios.tcgetattr(fd)
        attrs[2] = (attrs[2] & ~(termios.PARENB | termios.CSTOPB | termios.CSIZE | termios.CRTSCTS)) | (
            termios.CLOCAL | termios.CREAD | termios.CS8
        )
        attrs[4] = termios.B115200
        attrs[5] = termios.B115200
        termios.tcsetattr(fd, termios.TCSANOW, attrs)
        # Keep DTR=off and RTS=off so YD-ESP32-S3 does not corrupt UART framing
        fcntl.ioctl(fd, termios.TIOCMBIC, struct.pack("I", termios.TIOCM_DTR | termios.TIOCM_RTS))
        termios.tcflush(fd, termios.TCIFLUSH)
        return fd
    except Exception:
        os.close(fd)
        raise


def udp_probe_loop(target: SharedTarget, udp_port: int, hz: float, stop_ev: threading.Event) -> None:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    period = 1.0 / max(1.0, hz)
    seq = 0
    try:
        while not stop_ev.is_set():
            ip = target.get_ip()
            if ip:
                seq = (seq + 1) & 0xFFFFFFFF
                try:
                    sock.sendto(struct.pack("!I", seq), (ip, udp_port))
                except OSError:
                    pass
            stop_ev.wait(period)
    finally:
        sock.close()


def serial_reader_loop(
    port: str,
    broadcaster: Broadcaster,
    target: SharedTarget,
    log_path: pathlib.Path | None,
    stop_ev: threading.Event,
) -> None:
    log_file = log_path.open("a", encoding="utf-8") if log_path else None
    try:
        while not stop_ev.is_set():
            try:
                fd = open_serial_port(port)
            except OSError as exc:
                print(f"[SERIAL] Waiting for {port}: {exc}", flush=True)
                stop_ev.wait(2.0)
                continue

            print(f"[SERIAL] Connected to {port} (115200, DTR=off, RTS=off)", flush=True)
            buf = b""
            try:
                while not stop_ev.is_set():
                    r, _, _ = select.select([fd], [], [], 0.25)
                    if fd not in r:
                        continue
                    chunk = os.read(fd, 4096)
                    if not chunk:
                        time.sleep(0.05)
                        continue
                    buf += chunk
                    while b"\n" in buf:
                        raw_line, buf = buf.split(b"\n", 1)
                        line = raw_line.decode("utf-8", errors="replace").rstrip("\r")
                        if not line:
                            continue

                        m = RE_IP.search(line)
                        if m:
                            target.set_ip(m.group(1))

                        if line.startswith("{"):
                            try:
                                obj = json.loads(line)
                                if isinstance(obj, dict):
                                    if obj.get("ip"):
                                        target.set_ip(str(obj["ip"]))
                                    obj["received_at"] = (
                                        datetime.datetime.now().astimezone().isoformat(timespec="milliseconds")
                                    )
                                    out = json.dumps(obj, separators=(",", ":"))
                                    broadcaster.publish(out)
                                    if log_file:
                                        log_file.write(out + "\n")
                                        log_file.flush()
                            except json.JSONDecodeError:
                                pass
                        else:
                            print(line, flush=True)
            except OSError as exc:
                print(f"[SERIAL] Disconnected: {exc}", flush=True)
            finally:
                os.close(fd)
    finally:
        if log_file:
            log_file.close()


def make_handler(html_bytes: bytes, broadcaster: Broadcaster):
    class CsiHandler(http.server.BaseHTTPRequestHandler):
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

    return CsiHandler


class ThreadedHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def main() -> None:
    parser = argparse.ArgumentParser(description="TillYes Live Wi-Fi CSI Explorer Server")
    parser.add_argument("--port", default=DEFAULT_PORT, help=f"ESP32-S3 serial port (default: {DEFAULT_PORT})")
    parser.add_argument("--esp-ip", default="192.168.0.170", help="ESP32-S3 IP for 30 Hz UDP probes")
    parser.add_argument("--udp-port", type=int, default=3333, help="UDP probe port (default: 3333)")
    parser.add_argument("--probe-hz", type=float, default=30.0, help="UDP probe rate in Hz (default: 30)")
    parser.add_argument("--host", default="127.0.0.1", help="HTTP host (default: 127.0.0.1)")
    parser.add_argument("--http-port", type=int, default=8768, help="HTTP port (default: 8768)")
    parser.add_argument("--html", type=pathlib.Path, default=DEFAULT_HTML_PATH, help="Dashboard HTML path")
    parser.add_argument("--log", type=pathlib.Path, help="Optional JSONL file to record real CSI frames")
    args = parser.parse_args()

    if not args.html.exists():
        sys.exit(f"CSI dashboard HTML not found: {args.html}")

    html_bytes = args.html.read_bytes()
    broadcaster = Broadcaster()
    target = SharedTarget(args.esp_ip)
    stop_ev = threading.Event()

    t_ser = threading.Thread(
        target=serial_reader_loop,
        args=(args.port, broadcaster, target, args.log, stop_ev),
        daemon=True,
    )
    t_udp = threading.Thread(
        target=udp_probe_loop,
        args=(target, args.udp_port, args.probe_hz, stop_ev),
        daemon=True,
    )
    t_ser.start()
    t_udp.start()

    server = ThreadedHTTPServer((args.host, args.http_port), make_handler(html_bytes, broadcaster))
    print(f"TillYes Live Wi-Fi CSI Explorer running at http://{args.host}:{args.http_port}/", flush=True)
    print(f"Sending {args.probe_hz:.0f} Hz UDP probes to {args.esp_ip}:{args.udp_port} (auto-updates from ESP IP)", flush=True)

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopping CSI server...", flush=True)
    finally:
        stop_ev.set()
        server.shutdown()


if __name__ == "__main__":
    main()
