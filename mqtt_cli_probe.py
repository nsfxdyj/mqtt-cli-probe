#!/usr/bin/env python3
"""
mqtt-cli-probe
A lightweight CLI toolkit for MQTT broker diagnostics, stress testing,
and topic monitoring.

Author: nsfxdyj
License: MIT
"""

import argparse
import json
import random
import ssl
import statistics
import string
import sys
import threading
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Dict, List, Optional

import paho.mqtt.client as mqtt

# ---------------------------------------------------------------------------
# Data models
# ---------------------------------------------------------------------------

@dataclass
class ProbeResult:
    host: str
    port: int
    connected: bool
    tls: bool
    latency_ms: Optional[float] = None
    protocol_version: str = ""
    broker_info: str = ""
    error: str = ""
    timestamp: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())

@dataclass
class PubResult:
    host: str
    port: int
    topic: str
    count: int
    rate: int
    payload_size: int
    qos: int
    elapsed_sec: float
    published: int
    dropped: int
    throughput_msg_sec: float
    throughput_kb_sec: float
    timestamp: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())

@dataclass
class SubResult:
    host: str
    port: int
    topic: str
    duration_sec: float
    messages_received: int
    msg_rate_sec: float
    latency_ms_mean: Optional[float] = None
    latency_ms_p50: Optional[float] = None
    latency_ms_p99: Optional[float] = None
    per_topic_counts: Dict[str, int] = field(default_factory=dict)
    timestamp: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())

@dataclass
class QosResult:
    host: str
    port: int
    topic: str
    count: int
    results: Dict[int, dict] = field(default_factory=dict)
    timestamp: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def random_payload(size: int) -> bytes:
    """Generate a random ASCII payload of given size."""
    return ''.join(random.choices(string.ascii_letters + string.digits, k=size)).encode()

def now_ms() -> float:
    return time.time() * 1000

def make_client(host: str, port: int, username: Optional[str], password: Optional[str],
                use_tls: bool, protocol: int = mqtt.MQTTv311) -> mqtt.Client:
    """Create and configure an MQTT client with optional auth/TLS."""
    client = mqtt.Client(protocol=protocol)
    if username:
        client.username_pw_set(username, password)
    if use_tls:
        client.tls_set(cert_reqs=ssl.CERT_REQUIRED,
                       tls_version=ssl.PROTOCOL_TLS_CLIENT)
    return client

def save_report(data, path: str):
    """Save dataclass or dict to JSON file."""
    if hasattr(data, '__dataclass_fields__'):
        data = asdict(data)
    with open(path, 'w', encoding='utf-8') as f:
        json.dump(data, f, indent=2, ensure_ascii=False)
    print(f"\n[Report saved] {path}")

# ---------------------------------------------------------------------------
# Commands
# ---------------------------------------------------------------------------

def cmd_probe(args) -> int:
    result = ProbeResult(host=args.host, port=args.port, tls=args.tls)

    client = make_client(args.host, args.port, args.username, args.password, args.tls)

    connected_event = threading.Event()
    conn_rc = None

    def on_connect(c, userdata, flags, rc):
        nonlocal conn_rc
        conn_rc = rc
        connected_event.set()

    client.on_connect = on_connect

    try:
        t0 = time.time()
        client.connect(args.host, args.port, keepalive=5)
        client.loop_start()
        ok = connected_event.wait(timeout=5)
        latency = (time.time() - t0) * 1000
        client.loop_stop()
        client.disconnect()

        if ok and conn_rc == 0:
            result.connected = True
            result.latency_ms = round(latency, 2)
            # Attempt MQTTv5 probe for broker info
            try:
                v5_client = mqtt.Client(protocol=mqtt.MQTTv5)
                if args.username:
                    v5_client.username_pw_set(args.username, args.password)
                if args.tls:
                    v5_client.tls_set(cert_reqs=ssl.CERT_REQUIRED,
                                      tls_version=ssl.PROTOCOL_TLS_CLIENT)
                info_event = threading.Event()
                broker_info = {}
                def on_v5_connect(c, userdata, flags, rc, properties=None):
                    if hasattr(c, '_out_packet') and properties:
                        broker_info['props'] = str(properties)
                    info_event.set()
                v5_client.on_connect = on_v5_connect
                v5_client.connect(args.host, args.port, keepalive=3)
                v5_client.loop_start()
                info_event.wait(timeout=3)
                v5_client.loop_stop()
                v5_client.disconnect()
                result.protocol_version = "MQTTv5"
                if broker_info:
                    result.broker_info = broker_info.get('props', '')[:80]
            except Exception:
                result.protocol_version = "MQTTv3.1.1"
        else:
            result.connected = False
            result.error = f"Connection refused (rc={conn_rc})" if conn_rc is not None else "Timeout"
    except Exception as e:
        result.connected = False
        result.error = str(e)

    print(f"\n{'='*50}")
    print("  MQTT Broker Probe")
    print(f"{'='*50}")
    print(f"  Broker      : {result.host}:{result.port}")
    print(f"  Connected   : {'Yes' if result.connected else 'No'} (TLS: {'Yes' if result.tls else 'No'})")
    if result.latency_ms:
        print(f"  Latency     : {result.latency_ms} ms")
    if result.protocol_version:
        print(f"  Protocol    : {result.protocol_version}")
    if result.broker_info:
        print(f"  Broker Info : {result.broker_info}")
    if result.error:
        print(f"  Error       : {result.error}")
    print(f"{'='*50}\n")

    if args.report:
        save_report(result, args.report)
    return 0 if result.connected else 1


def cmd_pub(args) -> int:
    topic = args.topic
    count = args.count
    rate = args.rate
    qos = args.qos
    payload_size = args.payload_size

    client = make_client(args.host, args.port, args.username, args.password, args.tls)

    connected = threading.Event()
    client.on_connect = lambda c, u, f, rc: connected.set() if rc == 0 else None

    try:
        client.connect(args.host, args.port, keepalive=15)
        client.loop_start()
        if not connected.wait(timeout=5):
            print("[ERROR] Could not connect to broker.")
            return 1
    except Exception as e:
        print(f"[ERROR] Connection failed: {e}")
        return 1

    published = 0
    dropped = 0
    interval = 1.0 / rate if rate > 0 else 0
    payload = random_payload(payload_size)

    print(f"\nStarting publish stress test...")
    print(f"  Target: {args.host}:{args.port} | Topic: {topic}")
    print(f"  Count: {count} | Rate: {rate} msg/s | QoS: {qos} | Payload: {payload_size} bytes")
    print(f"  {'='*50}")

    t_start = time.time()
    for i in range(count):
        info = client.publish(topic, payload, qos=qos)
        if info.rc == 0:
            published += 1
        else:
            dropped += 1
        if interval > 0:
            time.sleep(interval)
    t_end = time.time()

    client.loop_stop()
    client.disconnect()

    elapsed = t_end - t_start
    throughput_msg = published / elapsed if elapsed > 0 else 0
    throughput_kb = (published * payload_size / 1024) / elapsed if elapsed > 0 else 0

    result = PubResult(
        host=args.host, port=args.port, topic=topic,
        count=count, rate=rate, payload_size=payload_size, qos=qos,
        elapsed_sec=round(elapsed, 3), published=published, dropped=dropped,
        throughput_msg_sec=round(throughput_msg, 2),
        throughput_kb_sec=round(throughput_kb, 2)
    )

    print(f"\n  Published : {published}/{count}")
    print(f"  Dropped   : {dropped}")
    print(f"  Elapsed   : {elapsed:.2f} s")
    print(f"  Throughput: {throughput_msg:.1f} msg/s ({throughput_kb:.1f} KiB/s)")
    print(f"  {'='*50}\n")

    if args.report:
        save_report(result, args.report)
    return 0


def cmd_sub(args) -> int:
    topic = args.topic
    duration = args.duration

    client = make_client(args.host, args.port, args.username, args.password, args.tls)

    latencies: List[float] = []
    msg_count = 0
    start_time = None
    per_topic: Dict[str, int] = {}
    lock = threading.Lock()

    def on_message(c, userdata, msg):
        nonlocal msg_count
        ts = now_ms()
        # If payload contains a timestamp (JSON with "ts"), compute latency
        latency = None
        try:
            payload_json = json.loads(msg.payload.decode())
            if isinstance(payload_json, dict) and 'ts' in payload_json:
                latency = ts - payload_json['ts']
        except Exception:
            pass
        with lock:
            msg_count += 1
            per_topic[msg.topic] = per_topic.get(msg.topic, 0) + 1
            if latency is not None:
                latencies.append(latency)

    connected = threading.Event()
    client.on_connect = lambda c, u, f, rc: (connected.set(), c.subscribe(topic)) if rc == 0 else None
    client.on_message = on_message

    try:
        client.connect(args.host, args.port, keepalive=15)
        client.loop_start()
        if not connected.wait(timeout=5):
            print("[ERROR] Could not connect/subscribe.")
            return 1
    except Exception as e:
        print(f"[ERROR] Connection failed: {e}")
        return 1

    print(f"\nMonitoring topic '{topic}' for {duration}s...")
    print(f"  Press Ctrl+C to stop early.\n")

    start_time = time.time()
    try:
        time.sleep(duration)
    except KeyboardInterrupt:
        pass

    elapsed = time.time() - start_time
    client.loop_stop()
    client.disconnect()

    with lock:
        total = msg_count

    rate = total / elapsed if elapsed > 0 else 0
    mean_lat = statistics.mean(latencies) if latencies else None
    p50_lat = statistics.median(latencies) if latencies else None
    p99_lat = sorted(latencies)[int(len(latencies)*0.99)] if len(latencies) >= 2 else (latencies[0] if latencies else None)

    result = SubResult(
        host=args.host, port=args.port, topic=topic,
        duration_sec=round(elapsed, 2), messages_received=total,
        msg_rate_sec=round(rate, 2),
        latency_ms_mean=round(mean_lat, 2) if mean_lat else None,
        latency_ms_p50=round(p50_lat, 2) if p50_lat else None,
        latency_ms_p99=round(p99_lat, 2) if p99_lat else None,
        per_topic_counts=dict(per_topic)
    )

    print(f"\n{'='*50}")
    print("  Subscription Monitor Results")
    print(f"{'='*50}")
    print(f"  Messages    : {total}")
    print(f"  Duration    : {elapsed:.1f} s")
    print(f"  Rate        : {rate:.1f} msg/s")
    if mean_lat:
        print(f"  Latency     : mean={mean_lat:.1f} ms, p50={p50_lat:.1f} ms, p99={p99_lat:.1f} ms")
    if per_topic:
        print(f"  Per-Topic   :")
        for t, c in sorted(per_topic.items()):
            print(f"    {t}: {c}")
    print(f"{'='*50}\n")

    if args.report:
        save_report(result, args.report)
    return 0


def cmd_qos(args) -> int:
    topic = args.topic
    count = args.count
    results: Dict[int, dict] = {}

    print(f"\nQoS Comparison Benchmark")
    print(f"  Target: {args.host}:{args.port} | Topic: {topic} | Messages: {count}")
    print(f"  {'='*50}")

    for qos in (0, 1, 2):
        client = make_client(args.host, args.port, args.username, args.password, args.tls)
        connected = threading.Event()
        client.on_connect = lambda c, u, f, rc: connected.set() if rc == 0 else None

        try:
            client.connect(args.host, args.port, keepalive=15)
            client.loop_start()
            if not connected.wait(timeout=5):
                print(f"[QoS {qos}] Connection failed, skipping.")
                continue
        except Exception as e:
            print(f"[QoS {qos}] Connection error: {e}, skipping.")
            continue

        payload = json.dumps({"ts": now_ms(), "seq": 0}).encode()
        t0 = time.time()
        published = 0
        for i in range(count):
            p = json.dumps({"ts": now_ms(), "seq": i}).encode()
            info = client.publish(topic, p, qos=qos)
            if info.rc == 0:
                published += 1
        # Allow in-flight messages to settle (especially QoS 1/2)
        settle = 2.0 if qos >= 1 else 0.5
        time.sleep(settle)
        elapsed = time.time() - t0

        client.loop_stop()
        client.disconnect()

        throughput = published / elapsed if elapsed > 0 else 0
        results[qos] = {
            "published": published,
            "elapsed_sec": round(elapsed, 3),
            "throughput_msg_sec": round(throughput, 2),
            "settle_sec": settle
        }
        print(f"  QoS {qos}: {published}/{count} published in {elapsed:.2f}s ({throughput:.1f} msg/s)")

    result = QosResult(
        host=args.host, port=args.port, topic=topic, count=count, results=results
    )

    print(f"\n  {'='*50}")
    print("  QoS Benchmark Summary")
    print(f"  {'='*50}")
    for qos, r in sorted(results.items()):
        print(f"  QoS {qos}: {r['throughput_msg_sec']} msg/s  ({r['published']} msgs, {r['elapsed_sec']}s)")
    print(f"  {'='*50}\n")

    if args.report:
        save_report(result, args.report)
    return 0


# ---------------------------------------------------------------------------
# Argument parser
# ---------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="mqtt-cli-probe",
        description="MQTT Broker Diagnostic & Stress Test CLI",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )

    # Global connection options
    parser.add_argument("-H", "--host", default="localhost", help="MQTT broker host (default: localhost)")
    parser.add_argument("-P", "--port", type=int, default=1883, help="MQTT broker port (default: 1883)")
    parser.add_argument("-u", "--username", default=None, help="Username")
    parser.add_argument("-pw", "--password", default=None, help="Password")
    parser.add_argument("--tls", action="store_true", help="Use TLS")

    sub = parser.add_subparsers(dest="command", required=True)

    # ---- probe ----
    probe_p = sub.add_parser("probe", help="Probe broker connectivity and latency")
    probe_p.add_argument("--report", default=None, help="Save JSON report to path")
    probe_p.set_defaults(func=cmd_probe)

    # ---- pub ----
    pub_p = sub.add_parser("pub", help="Publish stress test")
    pub_p.add_argument("-t", "--topic", required=True, help="Target topic")
    pub_p.add_argument("--count", type=int, default=1000, help="Number of messages (default: 1000)")
    pub_p.add_argument("--rate", type=int, default=100, help="Publish rate in msg/s (default: 100)")
    pub_p.add_argument("--payload-size", type=int, default=64, help="Payload size in bytes (default: 64)")
    pub_p.add_argument("--qos", type=int, choices=[0, 1, 2], default=0, help="QoS level (default: 0)")
    pub_p.add_argument("--report", default=None, help="Save JSON report to path")
    pub_p.set_defaults(func=cmd_pub)

    # ---- sub ----
    sub_p = sub.add_parser("sub", help="Subscribe and monitor topics")
    sub_p.add_argument("-t", "--topic", required=True, help="Topic filter to subscribe")
    sub_p.add_argument("--duration", type=int, default=60, help="Monitoring duration in seconds (default: 60)")
    sub_p.add_argument("--report", default=None, help="Save JSON report to path")
    sub_p.set_defaults(func=cmd_sub)

    # ---- qos ----
    qos_p = sub.add_parser("qos", help="QoS comparison benchmark")
    qos_p.add_argument("-t", "--topic", required=True, help="Target topic")
    qos_p.add_argument("--count", type=int, default=1000, help="Messages per QoS level (default: 1000)")
    qos_p.add_argument("--report", default=None, help="Save JSON report to path")
    qos_p.set_defaults(func=cmd_qos)

    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
