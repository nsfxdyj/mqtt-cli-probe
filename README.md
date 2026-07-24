# mqtt-cli-probe

A lightweight CLI toolkit for MQTT broker diagnostics, stress testing, and topic monitoring. Built for embedded engineers who need quick, scriptable insights into their MQTT infrastructure.

[![CI](https://github.com/nsfxdyj/mqtt-cli-probe/actions/workflows/ci.yml/badge.svg)](https://github.com/nsfxdyj/mqtt-cli-probe/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

## Features

- **Connection Probe** – Check broker reachability, TLS support, authentication, and round-trip latency.
- **Publish Stress Test** – Flood a topic with configurable rate, payload size, and QoS; reports throughput and dropped messages.
- **Subscribe Monitor** – Real-time topic monitor with message rate, latency stats, and per-topic counters.
- **QoS Benchmark** – Side-by-side comparison of QoS 0/1/2 delivery performance.
- **JSON Report** – Export all metrics to a structured JSON file for CI pipelines or dashboards.

## Install

```bash
pip install paho-mqtt
python mqtt_cli_probe.py --help
```

Or install from source:

```bash
git clone https://github.com/nsfxdyj/mqtt-cli-probe.git
cd mqtt-cli-probe
pip install -r requirements.txt
```

## Quick Start

### 1. Probe a Broker

```bash
python mqtt_cli_probe.py probe -H test.mosquitto.org -P 1883
```

### 2. Stress-Test Publish

```bash
python mqtt_cli_probe.py pub -H test.mosquitto.org -t benchmark/throughput \
    --count 10000 --rate 1000 --payload-size 256 --qos 1
```

### 3. Monitor a Topic

```bash
python mqtt_cli_probe.py sub -H test.mosquitto.org -t "sensors/+/temperature" \
    --duration 60 --report report.json
```

### 4. QoS Comparison

```bash
python mqtt_cli_probe.py qos -H test.mosquitto.org -t benchmark/qos \
    --count 5000 --report qos_report.json
```

## CLI Reference

```
usage: mqtt_cli_probe.py [-h] [-H HOST] [-P PORT] [-u USERNAME] [-pw PASSWORD]
                         [--tls]
                         {probe,pub,sub,qos} ...

MQTT Broker Diagnostic & Stress Test CLI

positional arguments:
  {probe,pub,sub,qos}   sub-commands
    probe               Probe broker connectivity and latency
    pub                 Publish stress test
    sub                 Subscribe and monitor topics
    qos                 QoS comparison benchmark

optional arguments:
  -H, --host            MQTT broker host (default: localhost)
  -P, --port            MQTT broker port (default: 1883)
  -u, --username        Username for authentication
  -pw, --password       Password for authentication
  --tls                 Use TLS connection
```

## Example Output

```
$ python mqtt_cli_probe.py probe -H test.mosquitto.org

=== MQTT Broker Probe ===
Broker     : test.mosquitto.org:1883
Connected  : Yes (TLS: No)
Latency    : 23.4 ms
Protocol   : MQTTv5 (fallback OK)
Broker Info: mosquitto version 2.0.18
```

## License

MIT © 2026 nsfxdyj
