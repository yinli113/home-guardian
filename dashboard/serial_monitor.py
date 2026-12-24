#!/usr/bin/env python3
"""Zero-dependency local web serial monitor for TillYes Home Guardian (01_pir).

Connects to the ESP32-S3 COM port with DTR=off and RTS=off (matching the
verified YD-ESP32-S3 UART configuration), parses boot provenance and motion
edge events, and streams real hardware data to a localhost dashboard via SSE.
"""

from __future__ import annotations

import argparse
from datetime import datetime
import errno
import fcntl
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import queue
import re
import select
import signal
import struct
import sys
import termios
import threading
import time
import tty

DEFAULT_PORT = "/dev/cu.usbmodem5D610967321"
DEFAULT_BAUD = 115200
DEFAULT_HOST = "127.0.0.1"
DEFAULT_HTTP_PORT = 8765

MAX_EVENTS = 200
MAX_RAW_LINES = 300

PROVENANCE_KEYS = (
    "FW_NAME",
    "FW_VERSION",
    "GIT_SHA",
    "BUILT",
    "FQBN",
    "PIR_PIN",
    "WARMUP_MS",
    "INIT_STATE",
)

RE_PROVENANCE = re.compile(
    r"^(FW_NAME|FW_VERSION|GIT_SHA|BUILT|FQBN|PIR_PIN|WARMUP_MS|INIT_STATE):\s*(.+)$"
)
RE_WARMUP_START = re.compile(r"^\[t=(\d+)\s*ms\]\s*\[WARMUP\]\s*Stabilising")
RE_READY = re.compile(r"^\[t=(\d+)\s*ms\]\s*\[READY\]")
RE_RISING = re.compile(
    r"^\[t=(\d+)\s*ms\]\s*\[(WARMUP|EVENT)\]\s*RISING_EDGE\s*\(LOW\s*->\s*HIGH\)"
    r"\s*\|\s*motion=(DETECTED)\s*\|\s*quiet_for_ms=(\d+)\s*\|\s*events=(\d+)$"
)
RE_FALLING = re.compile(
    r"^\[t=(\d+)\s*ms\]\s*\[(WARMUP|EVENT)\]\s*FALLING_EDGE\s*\(HIGH\s*->\s*LOW\)"
    r"\s*\|\s*motion=(CLEARED)\s*\|\s*active_for_ms=(\d+)\s*\|\s*events=(\d+)$"
)


def now_iso_local() -> str:
    return datetime.now().astimezone().strftime("%H:%M:%S")


def new_initial_state(port: str, baud: int) -> dict:
    return {
        "connection": {
            "status": "waiting",
            "port": port,
            "baud": baud,
            "message": "Opening serial port...",
        },
        "provenance": {key: None for key in PROVENANCE_KEYS},
        "sensor": {
            "phase": "UNKNOWN",
            "motion": "UNKNOWN",
            "events": 0,
            "warmup_edges": 0,
            "last_active_ms": None,
            "last_quiet_ms": None,
            "last_t_ms": None,
            "last_rx_at": None,
        },
        "events": [],
        "raw_lines": [],
    }


def parse_serial_line(line: str, state: dict, received_at: str | None = None) -> dict:
    """Parse one line from 01_pir Serial output and mutate state in place.

    Pure helper function safe for unit testing. Always records the raw line
    without altering sensor state for unrecognised bootloader/ROM text.
    """
    clean = line.rstrip("\r\n")
    ts = received_at if received_at is not None else now_iso_local()
    sensor = state["sensor"]
    sensor["last_rx_at"] = ts

    raw_entry = {"ts": ts, "line": clean}
    state["raw_lines"].append(raw_entry)
    if len(state["raw_lines"]) > MAX_RAW_LINES:
        del state["raw_lines"][: len(state["raw_lines"]) - MAX_RAW_LINES]

    stripped = clean.strip()
    if not stripped:
        return {"kind": "raw", "entry": raw_entry}

    m = RE_PROVENANCE.match(stripped)
    if m:
        key, value = m.group(1), m.group(2).strip()
        state["provenance"][key] = value
        if key == "INIT_STATE" and value in ("HIGH", "LOW"):
            sensor["motion"] = value
        return {"kind": "provenance", "key": key, "value": value, "entry": raw_entry}

    m = RE_WARMUP_START.match(stripped)
    if m:
        sensor["phase"] = "WARMUP"
        sensor["last_t_ms"] = int(m.group(1))
        return {"kind": "phase", "phase": "WARMUP", "entry": raw_entry}

    m = RE_READY.match(stripped)
    if m:
        sensor["phase"] = "READY"
        sensor["last_t_ms"] = int(m.group(1))
        return {"kind": "phase", "phase": "READY", "entry": raw_entry}

    m = RE_RISING.match(stripped)
    if m:
        t_ms = int(m.group(1))
        tag = m.group(2)
        quiet_ms = int(m.group(4))
        events_count = int(m.group(5))
        sensor["motion"] = "HIGH"
        sensor["last_t_ms"] = t_ms
        sensor["last_quiet_ms"] = quiet_ms
        sensor["events"] = events_count
        if tag == "WARMUP":
            sensor["warmup_edges"] += 1
            sensor["phase"] = "WARMUP"
        else:
            sensor["phase"] = "READY"
        event_obj = {
            "ts": ts,
            "t_ms": t_ms,
            "tag": tag,
            "edge": "RISING",
            "state": "HIGH",
            "duration_ms": quiet_ms,
            "events": events_count,
        }
        state["events"].append(event_obj)
        if len(state["events"]) > MAX_EVENTS:
            del state["events"][: len(state["events"]) - MAX_EVENTS]
        return {"kind": "edge", "event": event_obj, "entry": raw_entry}

    m = RE_FALLING.match(stripped)
    if m:
        t_ms = int(m.group(1))
        tag = m.group(2)
        active_ms = int(m.group(4))
        events_count = int(m.group(5))
        sensor["motion"] = "LOW"
        sensor["last_t_ms"] = t_ms
        sensor["last_active_ms"] = active_ms
        sensor["events"] = events_count
        if tag == "WARMUP":
            sensor["warmup_edges"] += 1
            sensor["phase"] = "WARMUP"
        else:
            sensor["phase"] = "READY"
        event_obj = {
            "ts": ts,
            "t_ms": t_ms,
            "tag": tag,
            "edge": "FALLING",
            "state": "LOW",
            "duration_ms": active_ms,
            "events": events_count,
        }
        state["events"].append(event_obj)
        if len(state["events"]) > MAX_EVENTS:
            del state["events"][: len(state["events"]) - MAX_EVENTS]
        return {"kind": "edge", "event": event_obj, "entry": raw_entry}

    return {"kind": "raw", "entry": raw_entry}


def snapshot_copy(state: dict) -> dict:
    return {
        "connection": dict(state["connection"]),
        "provenance": dict(state["provenance"]),
        "sensor": dict(state["sensor"]),
        "events": [dict(e) for e in state["events"]],
        "raw_lines": [dict(r) for r in state["raw_lines"]],
    }


def open_serial_port(port: str, baud: int) -> int:
    """Open macOS serial port in raw 8N1 mode with DTR=off and RTS=off."""
    baud_const = getattr(termios, f"B{baud}", None)
    if baud_const is None:
        raise ValueError(f"Unsupported baud rate on this OS: {baud}")

    fd = os.open(port, os.O_RDWR | os.O_NOCTTY | os.O_NONBLOCK)
    try:
        tty.setraw(fd)
        attrs = termios.tcgetattr(fd)
        attrs[2] = (attrs[2] & ~(termios.PARENB | termios.CSTOPB | termios.CSIZE | termios.CRTSCTS)) | (
            termios.CLOCAL | termios.CREAD | termios.CS8
        )
        attrs[4] = baud_const
        attrs[5] = baud_const
        termios.tcsetattr(fd, termios.TCSANOW, attrs)
        # Match verified `dtr=off rts=off` so YD-ESP32-S3 does not corrupt UART or reset
        modem_bits = struct.pack("I", termios.TIOCM_DTR | termios.TIOCM_RTS)
        fcntl.ioctl(fd, termios.TIOCMBIC, modem_bits)
        termios.tcflush(fd, termios.TCIFLUSH)
        return fd
    except Exception:
        os.close(fd)
        raise


class MonitorHub:
    """Thread-safe state store and SSE broadcaster."""

    def __init__(self, port: str, baud: int) -> None:
        self._lock = threading.Lock()
        self._state = new_initial_state(port, baud)
        self._clients: set[queue.Queue[str]] = set()

    def get_snapshot(self) -> dict:
        with self._lock:
            return snapshot_copy(self._state)

    def get_export_jsonl(self) -> str:
        with self._lock:
            lines = []
            lines.append(
                json.dumps(
                    {
                        "type": "metadata",
                        "connection": self._state["connection"],
                        "provenance": self._state["provenance"],
                        "sensor": self._state["sensor"],
                    }
                )
            )
            for ev in self._state["events"]:
                lines.append(json.dumps({"type": "event", **ev}))
            for raw in self._state["raw_lines"]:
                lines.append(json.dumps({"type": "raw", **raw}))
            return "\n".join(lines) + "\n"

    def set_connection(self, status: str, message: str) -> None:
        with self._lock:
            conn = self._state["connection"]
            if conn["status"] == status and conn["message"] == message:
                return
            conn["status"] = status
            conn["message"] = message
            payload = json.dumps(snapshot_copy(self._state))
        self._broadcast(payload)

    def ingest_line(self, line: str) -> None:
        with self._lock:
            parse_serial_line(line, self._state)
            payload = json.dumps(snapshot_copy(self._state))
        self._broadcast(payload)

    def subscribe(self) -> tuple[queue.Queue[str], str]:
        q: queue.Queue[str] = queue.Queue(maxsize=64)
        with self._lock:
            self._clients.add(q)
            initial = json.dumps(snapshot_copy(self._state))
        return q, initial

    def unsubscribe(self, q: queue.Queue[str]) -> None:
        with self._lock:
            self._clients.discard(q)

    def _broadcast(self, payload: str) -> None:
        with self._lock:
            clients = list(self._clients)
        for q in clients:
            try:
                q.put_nowait(payload)
            except queue.Full:
                try:
                    q.get_nowait()
                    q.put_nowait(payload)
                except (queue.Empty, queue.Full):
                    pass


class SerialWorker(threading.Thread):
    """Continuously reads newline-delimited serial data with auto-reconnect."""

    def __init__(self, hub: MonitorHub, port: str, baud: int, stop_event: threading.Event) -> None:
        super().__init__(daemon=True)
        self.hub = hub
        self.port = port
        self.baud = baud
        self.stop_event = stop_event

    def run(self) -> None:
        while not self.stop_event.is_set():
            fd = None
            try:
                fd = open_serial_port(self.port, self.baud)
                self.hub.set_connection("connected", f"Connected ({self.baud} baud, DTR=off, RTS=off)")
                buf = bytearray()
                while not self.stop_event.is_set():
                    ready, _, _ = select.select([fd], [], [], 0.25)
                    if not ready:
                        continue
                    try:
                        chunk = os.read(fd, 1024)
                    except BlockingIOError:
                        continue
                    except OSError as exc:
                        self.hub.set_connection("disconnected", f"Read error: {exc.strerror or exc}")
                        break
                    if not chunk:
                        self.hub.set_connection("disconnected", "Device closed or unplugged. Retrying...")
                        break
                    buf.extend(chunk)
                    while b"\n" in buf:
                        idx = buf.index(b"\n")
                        raw_line = bytes(buf[:idx])
                        del buf[: idx + 1]
                        text = raw_line.decode("utf-8", errors="replace").rstrip("\r")
                        self.hub.ingest_line(text)
            except FileNotFoundError:
                self.hub.set_connection("waiting", f"Port not found: {self.port}. Waiting...")
            except PermissionError:
                self.hub.set_connection("busy", f"Permission denied / port busy: {self.port}")
            except OSError as exc:
                if exc.errno in (errno.EBUSY, errno.EAGAIN, errno.EACCES):
                    self.hub.set_connection(
                        "busy",
                        f"Port busy ({self.port}). Close arduino-cli monitor (Ctrl+C) and retry.",
                    )
                else:
                    self.hub.set_connection("disconnected", f"Cannot open {self.port}: {exc.strerror or exc}")
            except ValueError as exc:
                self.hub.set_connection("disconnected", str(exc))
                return
            finally:
                if fd is not None:
                    try:
                        os.close(fd)
                    except OSError:
                        pass
            self.stop_event.wait(2.0)


DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <meta name="color-scheme" content="light dark" />
  <title>TillYes Home Guardian — Live PIR Monitor</title>
  <style>
    :root {
      --bg-light: #f6f7f9;
      --bg-dark: #0e1116;
      --card-light: #ffffff;
      --card-dark: #161b22;
      --border-light: #d8dee6;
      --border-dark: #2c3542;
      --text-light: #161b22;
      --text-dark: #e6edf3;
      --muted-light: #57606a;
      --muted-dark: #93a1b1;
      --accent-light: #0969da;
      --accent-dark: #58a6ff;
      --ok-light: #1a7f37;
      --ok-dark: #3fb950;
      --warn-light: #9a6700;
      --warn-dark: #d29922;
      --err-light: #cf222e;
      --err-dark: #f85149;
      --log-bg-light: #f0f3f6;
      --log-bg-dark: #0a0d12;
      --scroll-thumb-light: #aeb8c4;
      --scroll-thumb-dark: #45505e;
      --scroll-track-light: #e7ebf0;
      --scroll-track-dark: #141920;

      --bg: var(--bg-light);
      --card: var(--card-light);
      --border: var(--border-light);
      --text: var(--text-light);
      --muted: var(--muted-light);
      --accent: var(--accent-light);
      --ok: var(--ok-light);
      --warn: var(--warn-light);
      --err: var(--err-light);
      --log-bg: var(--log-bg-light);
      --scrollbar-thumb: var(--scroll-thumb-light);
      --scrollbar-track: var(--scroll-track-light);
      color-scheme: light dark;
    }

    @media (prefers-color-scheme: dark) {
      :root {
        --bg: var(--bg-dark);
        --card: var(--card-dark);
        --border: var(--border-dark);
        --text: var(--text-dark);
        --muted: var(--muted-dark);
        --accent: var(--accent-dark);
        --ok: var(--ok-dark);
        --warn: var(--warn-dark);
        --err: var(--err-dark);
        --log-bg: var(--log-bg-dark);
        --scrollbar-thumb: var(--scroll-thumb-dark);
        --scrollbar-track: var(--scroll-track-dark);
      }
    }

    @supports (color: light-dark(white, black)) {
      :root {
        --bg: light-dark(var(--bg-light), var(--bg-dark));
        --card: light-dark(var(--card-light), var(--card-dark));
        --border: light-dark(var(--border-light), var(--border-dark));
        --text: light-dark(var(--text-light), var(--text-dark));
        --muted: light-dark(var(--muted-light), var(--muted-dark));
        --accent: light-dark(var(--accent-light), var(--accent-dark));
        --ok: light-dark(var(--ok-light), var(--ok-dark));
        --warn: light-dark(var(--warn-light), var(--warn-dark));
        --err: light-dark(var(--err-light), var(--err-dark));
        --log-bg: light-dark(var(--log-bg-light), var(--log-bg-dark));
        --scrollbar-thumb: light-dark(var(--scroll-thumb-light), var(--scroll-thumb-dark));
        --scrollbar-track: light-dark(var(--scroll-track-light), var(--scroll-track-dark));
      }
    }

    * { box-sizing: border-box; }
    body {
      margin: 0;
      padding: 20px;
      background: var(--bg);
      color: var(--text);
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", system-ui, sans-serif;
      line-height: 1.45;
    }
    .container { max-width: 1080px; margin: 0 auto; display: grid; gap: 16px; }
    header {
      display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 12px;
      padding-bottom: 12px; border-bottom: 1px solid var(--border);
    }
    h1 { margin: 0; font-size: 1.25rem; font-weight: 700; }
    .subtitle { font-size: 0.85rem; color: var(--muted); font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }
    .badge {
      display: inline-flex; align-items: center; gap: 6px;
      font-size: 0.78rem; font-weight: 600; font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
      padding: 4px 10px; border-radius: 999px; border: 1px solid var(--border); background: var(--card);
    }
    .dot { width: 8px; height: 8px; border-radius: 50%; background: var(--muted); }
    .badge.connected { border-color: var(--ok); color: var(--ok); }
    .badge.connected .dot { background: var(--ok); }
    .badge.busy { border-color: var(--err); color: var(--err); }
    .badge.busy .dot { background: var(--err); }
    .badge.waiting, .badge.disconnected { border-color: var(--warn); color: var(--warn); }
    .badge.waiting .dot, .badge.disconnected .dot { background: var(--warn); }

    .grid-2 { display: grid; grid-template-columns: repeat(auto-fit, minmax(280px, 1fr)); gap: 16px; }
    .grid-4 { display: grid; grid-template-columns: repeat(auto-fit, minmax(170px, 1fr)); gap: 12px; }
    .card {
      background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 16px;
    }
    .label { font-size: 0.75rem; text-transform: uppercase; letter-spacing: 0.04em; color: var(--muted); margin-bottom: 6px; }
    .hero-state { font-size: 1.5rem; font-weight: 700; margin: 2px 0 4px; }
    .hero-state.high { color: var(--ok); }
    .hero-state.low { color: var(--muted); }
    .hero-state.warmup { color: var(--warn); }
    .metric { font-size: 1.35rem; font-weight: 700; font-variant-numeric: tabular-nums; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }
    .prov-grid { display: grid; grid-template-columns: auto 1fr; gap: 4px 12px; font-size: 0.85rem; }
    .prov-k { color: var(--muted); font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }
    .prov-v { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; word-break: break-all; }
    .conn-note { font-size: 0.82rem; color: var(--muted); margin-top: 6px; }

    .toolbar { display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 8px; margin-bottom: 10px; }
    .btn {
      font-size: 0.8rem; font-weight: 600; padding: 5px 11px; border-radius: 6px;
      border: 1px solid var(--border); background: var(--card); color: var(--text);
      text-decoration: none; cursor: pointer; display: inline-flex; align-items: center;
    }
    .btn:hover { border-color: var(--accent); color: var(--accent); }

    .log-console {
      height: 260px; overflow-y: auto; padding: 10px 12px;
      background: var(--log-bg); border: 1px solid var(--border); border-radius: 8px;
      font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 0.8rem;
      line-height: 1.45; white-space: pre-wrap; word-break: break-word;
      scrollbar-width: thin;
      scrollbar-color: var(--scrollbar-thumb) var(--scrollbar-track);
    }
    @supports not (scrollbar-color: auto) {
      .log-console::-webkit-scrollbar { width: 10px; height: 10px; }
      .log-console::-webkit-scrollbar-thumb { background: var(--scrollbar-thumb); border-radius: 6px; }
      .log-console::-webkit-scrollbar-track { background: var(--scrollbar-track); }
    }
    .log-line { display: flex; gap: 10px; }
    .log-ts { color: var(--muted); flex-shrink: 0; }
    .empty-msg { color: var(--muted); font-size: 0.85rem; padding: 16px 0; text-align: center; }
  </style>
</head>
<body>
  <div class="container">
    <header>
      <div>
        <h1>TillYes Home Guardian — Live PIR Monitor</h1>
        <div class="subtitle" id="port-subtitle">Real serial telemetry only · localhost</div>
      </div>
      <span class="badge waiting" id="conn-badge"><span class="dot"></span><span id="conn-text">WAITING</span></span>
    </header>

    <div class="grid-2">
      <div class="card" aria-live="polite">
        <div class="label">Current PIR State (GPIO 4)</div>
        <div class="hero-state" id="hero-state">WAITING FOR DATA</div>
        <div class="conn-note" id="conn-message">Connecting to serial port...</div>
      </div>
      <div class="card">
        <div class="label">Boot Provenance (Anti-Stale-Build Check)</div>
        <div class="prov-grid">
          <span class="prov-k">FW_NAME</span><span class="prov-v" id="p-fw-name">—</span>
          <span class="prov-k">FW_VERSION</span><span class="prov-v" id="p-fw-version">—</span>
          <span class="prov-k">GIT_SHA</span><span class="prov-v" id="p-git-sha">—</span>
          <span class="prov-k">BUILT</span><span class="prov-v" id="p-built">—</span>
          <span class="prov-k">PIR_PIN</span><span class="prov-v" id="p-pin">—</span>
          <span class="prov-k">INIT_STATE</span><span class="prov-v" id="p-init">—</span>
        </div>
      </div>
    </div>

    <div class="grid-4">
      <div class="card">
        <div class="label">Post-Warmup Events</div>
        <div class="metric" id="m-events">0</div>
      </div>
      <div class="card">
        <div class="label">Last Active (ms)</div>
        <div class="metric" id="m-active">—</div>
      </div>
      <div class="card">
        <div class="label">Last Quiet (ms)</div>
        <div class="metric" id="m-quiet">—</div>
      </div>
      <div class="card">
        <div class="label">Last Line Received</div>
        <div class="metric" id="m-rx">—</div>
      </div>
    </div>

    <div class="card">
      <div class="label">Motion Edge Timeline (Real RISING / FALLING Transitions)</div>
      <div id="timeline-wrap">
        <div class="empty-msg">Waiting for real motion edges...</div>
      </div>
    </div>

    <div class="card">
      <div class="toolbar">
        <span class="label" style="margin:0;">Raw Serial Console</span>
        <div style="display:flex; gap:8px;">
          <button type="button" class="btn" id="clear-ui-btn">Clear UI View</button>
          <a class="btn" href="/export.jsonl" download="tillyes_01_pir_session.jsonl">Download Session Log (.jsonl)</a>
        </div>
      </div>
      <div class="log-console" id="log-console"></div>
    </div>
  </div>

  <script>
    let hiddenRawCount = 0;
    let lastRawLength = 0;

    function esc(text) {
      return String(text).replace(/[&<>"']/g, (c) => (
        { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]
      ));
    }

    function renderTimeline(events) {
      const wrap = document.getElementById('timeline-wrap');
      if (!events || events.length === 0) {
        wrap.innerHTML = '<div class="empty-msg">Waiting for real motion edges...</div>';
        return;
      }
      const w = 960;
      const h = 110;
      const padL = 48;
      const padR = 16;
      const yHigh = 24;
      const yLow = 82;
      const tMin = events[0].t_ms;
      const tMax = Math.max(tMin + 1000, events[events.length - 1].t_ms);
      const xOf = (t) => padL + ((t - tMin) / (tMax - tMin)) * (w - padL - padR);

      let prevY = events[0].state === 'HIGH' ? yLow : yHigh;
      let d = `M ${padL} ${prevY}`;
      let dots = '';
      events.forEach((ev) => {
        const x = xOf(ev.t_ms).toFixed(1);
        const y = ev.state === 'HIGH' ? yHigh : yLow;
        d += ` L ${x} ${prevY} L ${x} ${y}`;
        const color = ev.state === 'HIGH' ? 'var(--ok)' : 'var(--muted)';
        dots += `<circle cx="${x}" cy="${y}" r="3.5" fill="${color}"><title>t=${ev.t_ms} ms [${ev.tag}] ${ev.edge} -> ${ev.state}</title></circle>`;
        prevY = y;
      });
      d += ` L ${w - padR} ${prevY}`;

      wrap.innerHTML = `
        <svg viewBox="0 0 ${w} ${h}" style="width:100%;height:auto;display:block;" role="img" aria-label="PIR motion edge timeline">
          <line x1="${padL}" y1="${yHigh}" x2="${w - padR}" y2="${yHigh}" stroke="var(--border)" stroke-dasharray="4 4" />
          <line x1="${padL}" y1="${yLow}" x2="${w - padR}" y2="${yLow}" stroke="var(--border)" stroke-dasharray="4 4" />
          <text x="6" y="${yHigh + 4}" fill="var(--muted)" font-size="11" font-family="ui-monospace, monospace">HIGH</text>
          <text x="6" y="${yLow + 4}" fill="var(--muted)" font-size="11" font-family="ui-monospace, monospace">LOW</text>
          <path d="${d}" fill="none" stroke="var(--accent)" stroke-width="2.5" stroke-linejoin="round" />
          ${dots}
          <text x="${padL}" y="${h - 4}" fill="var(--muted)" font-size="10" font-family="ui-monospace, monospace">${tMin} ms</text>
          <text x="${w - padR}" y="${h - 4}" text-anchor="end" fill="var(--muted)" font-size="10" font-family="ui-monospace, monospace">${tMax} ms</text>
        </svg>`;
    }

    function applyState(state) {
      const conn = state.connection || {};
      const badge = document.getElementById('conn-badge');
      badge.className = 'badge ' + (conn.status || 'waiting');
      document.getElementById('conn-text').textContent = (conn.status || 'WAITING').toUpperCase();
      document.getElementById('port-subtitle').textContent =
        `${conn.port || '—'} · ${conn.baud || '—'} baud · real hardware telemetry only`;
      document.getElementById('conn-message').textContent = conn.message || '';

      const p = state.provenance || {};
      document.getElementById('p-fw-name').textContent = p.FW_NAME || '—';
      document.getElementById('p-fw-version').textContent = p.FW_VERSION || '—';
      document.getElementById('p-git-sha').textContent = p.GIT_SHA || '—';
      document.getElementById('p-built').textContent = p.BUILT || '—';
      document.getElementById('p-pin').textContent = p.PIR_PIN || '—';
      document.getElementById('p-init').textContent = p.INIT_STATE || '—';

      const s = state.sensor || {};
      const hero = document.getElementById('hero-state');
      if (s.motion === 'HIGH') {
        hero.textContent = 'MOTION DETECTED — HIGH (3.3V)';
        hero.className = 'hero-state high';
      } else if (s.phase === 'WARMUP') {
        hero.textContent = 'WARMING UP (30 s)';
        hero.className = 'hero-state warmup';
      } else if (s.motion === 'LOW') {
        hero.textContent = 'IDLE — LOW (0V)';
        hero.className = 'hero-state low';
      } else {
        hero.textContent = 'WAITING FOR DATA';
        hero.className = 'hero-state';
      }

      document.getElementById('m-events').textContent = String(s.events ?? 0);
      document.getElementById('m-active').textContent = s.last_active_ms !== null && s.last_active_ms !== undefined ? String(s.last_active_ms) : '—';
      document.getElementById('m-quiet').textContent = s.last_quiet_ms !== null && s.last_quiet_ms !== undefined ? String(s.last_quiet_ms) : '—';
      document.getElementById('m-rx').textContent = s.last_rx_at || '—';

      renderTimeline(state.events || []);

      const raw = state.raw_lines || [];
      lastRawLength = raw.length;
      if (hiddenRawCount > raw.length) hiddenRawCount = 0;
      const visible = raw.slice(hiddenRawCount);
      const logEl = document.getElementById('log-console');
      const atBottom = logEl.scrollHeight - logEl.scrollTop - logEl.clientHeight < 40;
      logEl.innerHTML = visible.map((r) =>
        `<div class="log-line"><span class="log-ts">[${esc(r.ts)}]</span><span>${esc(r.line)}</span></div>`
      ).join('');
      if (atBottom) logEl.scrollTop = logEl.scrollHeight;
    }

    document.getElementById('clear-ui-btn').addEventListener('click', () => {
      hiddenRawCount = lastRawLength;
      document.getElementById('log-console').innerHTML = '';
    });

    const source = new EventSource('/events');
    source.onmessage = (ev) => {
      try { applyState(JSON.parse(ev.data)); } catch (_) {}
    };
  </script>
</body>
</html>
"""


def make_handler(hub: MonitorHub):
    class MonitorHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args) -> None:
            return

        def _send_bytes(self, status: int, content_type: str, body: bytes, extra_headers: dict[str, str] | None = None) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            if extra_headers:
                for k, v in extra_headers.items():
                    self.send_header(k, v)
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            path = self.path.split("?", 1)[0]
            if path == "/":
                self._send_bytes(200, "text/html; charset=utf-8", DASHBOARD_HTML.encode("utf-8"))
                return
            if path == "/api/state":
                payload = json.dumps(hub.get_snapshot()).encode("utf-8")
                self._send_bytes(200, "application/json; charset=utf-8", payload)
                return
            if path == "/export.jsonl":
                payload = hub.get_export_jsonl().encode("utf-8")
                self._send_bytes(
                    200,
                    "application/x-ndjson; charset=utf-8",
                    payload,
                    {"Content-Disposition": 'attachment; filename="tillyes_01_pir_session.jsonl"'},
                )
                return
            if path == "/events":
                q, initial = hub.subscribe()
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream; charset=utf-8")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("Connection", "keep-alive")
                self.end_headers()
                try:
                    self.wfile.write(f"data: {initial}\n\n".encode("utf-8"))
                    self.wfile.flush()
                    while True:
                        try:
                            msg = q.get(timeout=15.0)
                            self.wfile.write(f"data: {msg}\n\n".encode("utf-8"))
                        except queue.Empty:
                            self.wfile.write(b": keepalive\n\n")
                        self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError, OSError):
                    pass
                finally:
                    hub.unsubscribe(q)
                return
            self._send_bytes(404, "text/plain; charset=utf-8", b"Not Found")

    return MonitorHandler


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Local zero-dependency web serial monitor for TillYes Home Guardian (01_pir)."
    )
    parser.add_argument("--port", default=DEFAULT_PORT, help=f"Serial port (default: {DEFAULT_PORT})")
    parser.add_argument("--baud", type=int, default=DEFAULT_BAUD, help=f"Baud rate (default: {DEFAULT_BAUD})")
    parser.add_argument("--host", default=DEFAULT_HOST, help=f"HTTP bind host (default: {DEFAULT_HOST})")
    parser.add_argument("--http-port", type=int, default=DEFAULT_HTTP_PORT, help=f"HTTP port (default: {DEFAULT_HTTP_PORT})")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    hub = MonitorHub(args.port, args.baud)
    stop_event = threading.Event()
    worker = SerialWorker(hub, args.port, args.baud, stop_event)
    worker.start()

    server = ThreadingHTTPServer((args.host, args.http_port), make_handler(hub))
    server.daemon_threads = True

    def handle_signal(signum, frame) -> None:
        stop_event.set()
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    print(f"TillYes Home Guardian Monitor Board running at http://{args.host}:{args.http_port}")
    print(f"Serial target: {args.port} @ {args.baud} baud (DTR=off, RTS=off)")
    print("Press Ctrl+C to stop.")
    try:
        server.serve_forever()
    finally:
        stop_event.set()
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
