# mqtt2influxdb

[![PyPI](https://img.shields.io/pypi/v/mqtt2influxdb.svg)](https://pypi.org/project/mqtt2influxdb/)
[![GitHub Actions](https://img.shields.io/github/actions/workflow/status/hardwario/mqtt2influxdb/publish.yml)](https://github.com/hardwario/mqtt2influxdb/actions)
[![GitHub Actions](https://img.shields.io/github/actions/workflow/status/hardwario/mqtt2influxdb/test.yml)](https://github.com/hardwario/mqtt2influxdb/actions)
[![GitHub Release](https://img.shields.io/github/v/release/hardwario/mqtt2influxdb?sort=semver)](https://github.com/hardwario/mqtt2influxdb/releases)
[![GitHub License](https://img.shields.io/github/license/hardwario/mqtt2influxdb)](https://github.com/hardwario/mqtt2influxdb/blob/main/LICENSE)

A Python bridge between MQTT messaging and the InfluxDB time-series database, version 3, 2 or 1.8+. Subscribe to MQTT topics, process incoming messages, and write data points to InfluxDB.

> **Looking for a single binary?** [sinqtt](https://github.com/hardwario/sinqtt) is a Rust version of this bridge. It reads the same configuration files and runs without Python, as a 5 MB binary for Linux, macOS or Windows, or as a Docker image.

---

## Features

- Subscribe to multiple MQTT topics with wildcard support (`+`, `#`)
- Write data to InfluxDB 3, 2 or 1.8+ with tags and fields, in batches when many messages arrive
- Keep points in memory while InfluxDB is unavailable and write them with their original time later
- Support for both JSON and raw string payloads
- JSONPath extraction from message payloads
- Mathematical expressions for computed fields
- Cron-based scheduling for conditional writes
- HTTP forwarding of processed data
- Base64 decoding support
- Daemon mode with automatic reconnection

---

## Requirements

- Python 3.10+
- InfluxDB 3 (Cloud or self-hosted), InfluxDB 2, or InfluxDB 1.8 and newer
- MQTT broker (Mosquitto, etc.)

---

## Installation

Using [uv](https://docs.astral.sh/uv/) (recommended):

```bash
uv tool install mqtt2influxdb
```

Using pip:

```bash
pip install mqtt2influxdb
```

---

## Quick Start

1. Create a configuration file `config.yml`:

```yaml
mqtt:
  host: localhost
  port: 1883

influxdb:
  host: localhost
  port: 8181
  token: your-api-token
  org: your-organization
  bucket: your-bucket

points:
  - measurement: temperature
    topic: sensors/+/temperature
    fields:
      value: $.payload
    tags:
      sensor_id: $.topic[1]
```

2. Run the bridge:

```bash
mqtt2influxdb -c config.yml
```

---

## CLI Usage

```
mqtt2influxdb [OPTIONS]

Options:
  -c, --config FILE  Path to configuration file (YAML)  [required]
  -D, --debug        Enable debug logging
  -o, --output FILE  Log output file path
  -t, --test         Validate configuration without running
  -d, --daemon       Daemon mode: retry on error
  --version          Show version
  --help             Show this message and exit
```

`--test` also finds JSONPaths and expressions that can never work, such as `$.paylod` or `$.topic[5]` for a topic with three levels. It cannot check the names inside the payload. A normal start logs these problems as warnings and continues.

---

## Configuration Reference

### MQTT Section

```yaml
mqtt:
  host: localhost          # Broker hostname
  port: 1883               # Broker port
  username: user           # Optional authentication
  password: pass
  cafile: /path/to/ca.crt  # Optional TLS
  certfile: /path/to/cert  # Optional client certificate (enables TLS)
  keyfile: /path/to/key
```

### InfluxDB Section

```yaml
influxdb:
  host: localhost          # InfluxDB hostname (http://, use https://... for TLS)
  port: 8181               # InfluxDB port (8086 for InfluxDB 2 and 1, usually 443 for https://...)
  token: your-api-token    # API token
  org: your-organization   # Organization name
  bucket: your-bucket      # Default bucket
  enable_gzip: false       # Optional gzip compression
```

With InfluxDB 2:

- Set `port: 8086`, unless you changed it in InfluxDB.
- Create the organization and the bucket first. Unlike InfluxDB 3 Core, InfluxDB 2 does not create a missing bucket and refuses the points.
- Points older than the retention period of the bucket are refused.

With InfluxDB 1.8 and newer:

```yaml
influxdb:
  host: localhost
  port: 8086
  token: user:password     # Any text if InfluxDB has no login
  org: any                 # Required here, but InfluxDB 1 ignores it
  bucket: your-database    # Or your-database/retention-policy
```

- Create the database first. The user needs the permission to write to it.
- Use a password without spaces and accented letters, such as `ě`.

### Points Section

```yaml
points:
  - measurement: temperature
    topic: node/+/thermometer/+/temperature
    bucket: custom_bucket   # Optional: override default bucket
    schedule: '0 * * * *'   # Optional: cron filter
    fields:
      value: $.payload
      converted:
        value: $.payload.raw
        type: float
      calculated: = 32 + ($.payload.celsius * 9 / 5)
    tags:
      id: $.topic[1]
      channel: $.topic[3]
```

### Type Conversion

Fields support optional type conversion:

```yaml
fields:
  temperature:
    value: $.payload.temp
    type: float
```

| Type | Description | Example |
|------|-------------|---------|
| `float` | Floating-point number | `"123"` → `123.0` |
| `int` | Integer number | `"42"` → `42` |
| `str` | String | `123` → `"123"` |
| `bool` | Boolean | `1` → `true` |
| `booltoint` | Boolean converted to 0/1 | `true` → `1` |

InfluxDB keeps the type of the first value of a field and rejects other types. If a sensor sends both `22.5` and `22`, use `type: float`, or the bridge logs an error and the whole numbers are not stored.

### Payload Formats

Both JSON and raw string payloads are supported:

| Payload | Parsed As | `$.payload` Value |
|---------|-----------|-------------------|
| `25.5` | JSON number | `25.5` (float) |
| `{"temp": 25}` | JSON object | `{"temp": 25}` |
| `[1, 2, 3]` | JSON array | `[1, 2, 3]` |
| `"hello"` | JSON string | `"hello"` |
| `ON` | Raw string | `"ON"` |
| `Device ready` | Raw string | `"Device ready"` |

Raw strings are useful for simple MQTT messages like Tasmota power states (`ON`/`OFF`) or status messages.

### JSONPath Syntax

- `$.payload` - Entire payload (JSON or raw string)
- `$.payload.temperature` - Nested field (JSON only)
- `$.payload.data[0]` - Array index (JSON only)
- `$.topic[n]` - Topic segment (0-indexed)
- `$.payload['pm2.5']` - Field with special characters (dot, space, etc.)

**Special Characters:** Use bracket notation with quotes for field names containing dots, spaces, or other reserved characters:

```yaml
# For payload: {"air_quality_sensor": {"pm2.5": 5}}
fields:
  pm25: $.payload.air_quality_sensor['pm2.5']
```

### Environment Variables

Use `${VAR}` or `${VAR:default}` syntax to substitute environment variables in any string value.

```yaml
mqtt:
  host: ${MQTT2INFLUXDB_MQTT_HOST:localhost}
  port: ${MQTT2INFLUXDB_MQTT_PORT:1883}
  username: ${MQTT2INFLUXDB_MQTT_USERNAME:}
  password: ${MQTT2INFLUXDB_MQTT_PASSWORD:}

influxdb:
  host: ${MQTT2INFLUXDB_INFLUXDB_HOST:localhost}
  port: ${MQTT2INFLUXDB_INFLUXDB_PORT:8181}
  token: ${MQTT2INFLUXDB_INFLUXDB_TOKEN}
  org: ${MQTT2INFLUXDB_INFLUXDB_ORG:default}
  bucket: ${MQTT2INFLUXDB_INFLUXDB_BUCKET:metrics}
```

- `${VAR}` - Required variable (error if not set)
- `${VAR:default}` - Optional variable with default value
- `${VAR:}` - Optional variable with empty default

### Optional HTTP Forwarding

```yaml
http:
  destination: https://example.com/api
  action: post             # post, put, patch, delete, get or head
  username: user           # Optional authentication
  password: pass

points:
  - measurement: temperature
    topic: sensors/+/temperature
    fields:
      value: $.payload
    httpcontent:           # Data to send, as an HTML form
      sensor: $.topic[1]
      temperature: $.payload
```

Requests are sent in the background, one by one in the order of the messages, so a slow server does not delay the writing to InfluxDB. A failed request is logged and not repeated. If too many requests are waiting (10 MB, about 10,000 usual ones), the oldest are dropped and their number is logged.

### Optional Base64 Decoding

```yaml
base64decode:
  source: $.payload.data
  target: data
```

---

## Development

```bash
git clone https://github.com/hardwario/mqtt2influxdb.git
cd mqtt2influxdb
uv sync
uv run mqtt2influxdb -c config-tower.yml --debug
```

---

## License

This project is licensed under the **MIT License** - see the [LICENSE](LICENSE) file for details.

---

Made with ❤ by [**HARDWARIO a.s.**](https://www.hardwario.com/) in the heart of Europe.
