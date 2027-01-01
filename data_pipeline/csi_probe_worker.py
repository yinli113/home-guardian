#!/usr/bin/env python3
"""TillYes Home Guardian — Phase 5 Auto-Discovering LAN Wi-Fi CSI UDP Probe Worker.

100% local-first:
  - Subscribes to local Mosquitto LWT status topics (`home/+/+/status`).
  - Automatically discovers every online Wi-Fi CSI node (`role == "wifi_csi"`,
    e.g. `csi01` in `bedroom` and `csi02` in `bathroom`) from retained status payloads.
  - Enforces strict private-LAN-only target IPs (never sends packets to public IPs).
  - Sends lightweight 8-byte staggered UDP probe packets over local Wi-Fi at `--hz` Hz
    so the home router transmits steady 802.11 LLTF frames to every CSI node without
    any USB tether to the Mac.

Usage:
  # Auto-discover all CSI nodes via local Mosquitto and probe at 25 Hz:
  .venv/bin/python data_pipeline/csi_probe_worker.py --broker 192.168.0.24 --hz 25

  # Optionally include a static LAN target alongside MQTT auto-discovery:
  .venv/bin/python data_pipeline/csi_probe_worker.py --broker 192.168.0.24 --target 192.168.0.85:3333
"""

from __future__ import annotations

import argparse
import dataclasses
import ipaddress
import json
import signal
import socket
import struct
import sys
import threading
import time
from typing import Any

import paho.mqtt.client as mqtt

DEFAULT_UDP_PORT = 3333
DEFAULT_PROBE_HZ = 25.0


@dataclasses.dataclass(frozen=True)
class CsiTarget:
    location: str
    device_id: str
    ip: str
    udp_port: int = DEFAULT_UDP_PORT
    online: bool = True
    chip: str = "UNKNOWN"
    channel: int = 0


def is_local_lan_ip(host: str) -> bool:
    """Only permit private RFC1918, loopback, or link-local IPv4/IPv6 addresses."""
    try:
        addr = ipaddress.ip_address(host.strip())
    except ValueError:
        return False
    return bool(addr.is_private or addr.is_loopback or addr.is_link_local)


def parse_csi_status(topic: str, payload: dict[str, Any]) -> CsiTarget | None:
    """Extract a CSI node UDP target from `home/<location>/<device_id>/status`.

    Returns None for non-CSI devices (e.g. sensor01, cam01).
    Raises ValueError if an online CSI payload advertises a non-LAN IP address.
    """
    parts = topic.split("/")
    location = str(payload.get("location") or (parts[1] if len(parts) >= 4 else "unknown"))
    device_id = str(payload.get("device_id") or (parts[2] if len(parts) >= 4 else "unknown"))
    role = str(payload.get("role", "")).lower()
    fw_name = str(payload.get("fw_name", "")).lower()
    link_topology = str(payload.get("link_topology", "")).strip().lower()

    is_peer_local = (
        link_topology == "peer_local"
        or role in ("wifi_csi_peer_tx", "wifi_csi_peer_rx")
        or fw_name.startswith("11_peer_local")
    )
    if is_peer_local:
        # Dedicated ESP-NOW peer_local links generate their own 25 Hz HT20 beacons;
        # mark paused/offline in the UDP prober so we never waste Wi-Fi airtime probing them.
        return CsiTarget(
            location=location,
            device_id=device_id,
            ip=str(payload.get("ip", "")).strip(),
            udp_port=DEFAULT_UDP_PORT,
            online=False,
            chip=str(payload.get("chip", "UNKNOWN")),
            channel=0,
        )

    is_csi_node = (
        role == "wifi_csi"
        or fw_name.startswith("10_wifi_csi")
        or device_id.lower().startswith("csi")
    )
    if not is_csi_node:
        return None

    status = str(payload.get("status", "")).lower()
    online = status == "online"
    ip_str = str(payload.get("ip", "")).strip()

    try:
        udp_port = int(payload.get("udp_probe_port", DEFAULT_UDP_PORT))
    except (TypeError, ValueError):
        udp_port = DEFAULT_UDP_PORT
    if udp_port <= 0 or udp_port > 65535:
        udp_port = DEFAULT_UDP_PORT

    try:
        channel = int(payload.get("channel", 0))
    except (TypeError, ValueError):
        channel = 0

    chip = str(payload.get("chip", "UNKNOWN"))

    if not online:
        return CsiTarget(
            location=location,
            device_id=device_id,
            ip=ip_str,
            udp_port=udp_port,
            online=False,
            chip=chip,
            channel=channel,
        )

    if not ip_str:
        return None

    if not is_local_lan_ip(ip_str):
        raise ValueError(f"Refusing non-LAN CSI node IP: {ip_str}")

    return CsiTarget(
        location=location,
        device_id=device_id,
        ip=ip_str,
        udp_port=udp_port,
        online=True,
        chip=chip,
        channel=channel,
    )


def parse_static_target(spec: str, idx: int) -> CsiTarget:
    """Parse `IP` or `IP:PORT` CLI argument into a validated LAN CsiTarget."""
    raw = spec.strip()
    if ":" in raw:
        host, port_s = raw.rsplit(":", 1)
        port = int(port_s)
    else:
        host, port = raw, DEFAULT_UDP_PORT

    if not is_local_lan_ip(host):
        raise ValueError(f"Refusing non-LAN static target IP: {host}")
    if port <= 0 or port > 65535:
        raise ValueError(f"Invalid UDP port: {port}")

    return CsiTarget(
        location="static",
        device_id=f"static{idx:02d}",
        ip=host,
        udp_port=port,
        online=True,
        chip="STATIC",
    )


class CsiTargetRegistry:
    """Thread-safe registry of discovered online CSI targets."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._targets: dict[tuple[str, str], CsiTarget] = {}

    def update(self, target: CsiTarget) -> tuple[bool, CsiTarget | None]:
        """Insert or update a target. Returns (changed, previous_target)."""
        key = (target.location, target.device_id)
        with self._lock:
            prev = self._targets.get(key)
            if not target.online:
                if prev is None:
                    self._targets[key] = target
                    return True, None
                updated = dataclasses.replace(prev, online=False)
                changed = prev.online is not False
                self._targets[key] = updated
                return changed, prev

            changed = (
                prev is None
                or not prev.online
                or prev.ip != target.ip
                or prev.udp_port != target.udp_port
            )
            self._targets[key] = target
            return changed, prev

    def active_targets(self) -> list[CsiTarget]:
        with self._lock:
            return sorted(
                [t for t in self._targets.values() if t.online and t.ip],
                key=lambda t: (t.location, t.device_id),
            )


def udp_probe_loop(
    registry: CsiTargetRegistry,
    hz: float,
    stop_ev: threading.Event,
) -> None:
    """Send lightweight 8-byte staggered UDP probes to every online CSI node."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    period = 1.0 / max(1.0, hz)
    seq = 0
    sent_since_log = 0
    err_since_log = 0
    last_log_t = time.monotonic()

    try:
        while not stop_ev.is_set():
            cycle_start = time.monotonic()
            targets = registry.active_targets()
            n = len(targets)

            if n > 0:
                seq = (seq + 1) & 0xFFFFFFFF
                ts_ms = int(time.time() * 1000) & 0xFFFFFFFF
                payload = struct.pack("!II", seq, ts_ms)
                # Slight stagger across nodes prevents simultaneous Wi-Fi burst collisions
                stagger = min(0.004, period / (2.0 * n)) if n > 1 else 0.0
                for idx, tgt in enumerate(targets):
                    try:
                        sock.sendto(payload, (tgt.ip, tgt.udp_port))
                        sent_since_log += 1
                    except OSError:
                        err_since_log += 1
                    if idx + 1 < n and stagger > 0.0:
                        stop_ev.wait(stagger)
                        if stop_ev.is_set():
                            break

            now = time.monotonic()
            if now - last_log_t >= 30.0:
                names = ", ".join(f"{t.device_id}@{t.location}({t.ip})" for t in targets) or "none"
                print(
                    f"[CSI-PROBE] active={n} [{names}] | sent_30s={sent_since_log} | errs={err_since_log}",
                    flush=True,
                )
                sent_since_log = 0
                err_since_log = 0
                last_log_t = now

            elapsed = time.monotonic() - cycle_start
            wait_s = max(0.001, period - elapsed)
            stop_ev.wait(wait_s)
    finally:
        sock.close()


def run_worker(
    broker: str,
    port: int,
    hz: float,
    static_targets: list[str],
) -> None:
    registry = CsiTargetRegistry()
    for idx, spec in enumerate(static_targets, start=1):
        tgt = parse_static_target(spec, idx)
        registry.update(tgt)
        print(f"[CSI-PROBE] Added static LAN target -> {tgt.ip}:{tgt.udp_port}", flush=True)

    stop_ev = threading.Event()

    def _handle_sig(_signum: int, _frame: Any) -> None:
        stop_ev.set()

    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)

    probe_thread = threading.Thread(
        target=udp_probe_loop,
        args=(registry, hz, stop_ev),
        daemon=True,
    )
    probe_thread.start()

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="tillyes-csi-probe-worker")

    def on_connect(cli: mqtt.Client, _userdata: Any, _flags: Any, rc: Any, _props: Any = None) -> None:
        print(f"[CSI-PROBE] Connected to MQTT {broker}:{port} (rc={rc}); subscribing home/+/+/status", flush=True)
        cli.subscribe("home/+/+/status", qos=1)

    def on_message(_cli: mqtt.Client, _userdata: Any, msg: mqtt.MQTTMessage) -> None:
        try:
            payload = json.loads(msg.payload.decode("utf-8", errors="replace"))
        except json.JSONDecodeError:
            return
        if not isinstance(payload, dict):
            return
        try:
            target = parse_csi_status(msg.topic, payload)
        except ValueError as exc:
            print(f"[CSI-PROBE] SECURITY REJECT on {msg.topic}: {exc}", flush=True)
            return
        if target is None:
            return
        changed, _prev = registry.update(target)
        if changed:
            if target.online:
                print(
                    f"[CSI-PROBE] DISCOVERED {target.device_id} ({target.location}, {target.chip}) "
                    f"ONLINE -> probing {target.ip}:{target.udp_port} @ {hz:.1f} Hz",
                    flush=True,
                )
            else:
                print(
                    f"[CSI-PROBE] {target.device_id} ({target.location}) OFFLINE (LWT) -> paused probes",
                    flush=True,
                )

    client.on_connect = on_connect
    client.on_message = on_message
    client.reconnect_delay_set(min_delay=1, max_delay=15)
    client.connect(broker, port, keepalive=30)
    client.loop_start()

    try:
        while not stop_ev.is_set():
            stop_ev.wait(0.5)
    finally:
        print("[CSI-PROBE] Shutting down...", flush=True)
        stop_ev.set()
        client.loop_stop()
        client.disconnect()
        probe_thread.join(timeout=2.0)


def main() -> None:
    parser = argparse.ArgumentParser(description="TillYes Auto-Discovering LAN Wi-Fi CSI UDP Probe Worker")
    parser.add_argument("--broker", default="192.168.0.24", help="Local Mosquitto broker IP (default: 192.168.0.24)")
    parser.add_argument("--port", type=int, default=1883, help="Local Mosquitto port (default: 1883)")
    parser.add_argument(
        "--hz",
        type=float,
        default=DEFAULT_PROBE_HZ,
        help=f"UDP probe frequency per CSI node in Hz (default: {DEFAULT_PROBE_HZ})",
    )
    parser.add_argument(
        "--target",
        action="append",
        default=[],
        help="Optional static LAN IP[:PORT] to probe in addition to MQTT auto-discovery (repeatable)",
    )
    args = parser.parse_args()
    run_worker(args.broker, args.port, args.hz, args.target)


if __name__ == "__main__":
    main()
