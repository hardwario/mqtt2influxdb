# AGENTS.md

Guidance for AI coding agents and contributors working on mqtt2influxdb. User documentation,
including the configuration reference, is in [README.md](README.md). If a change makes a
statement here wrong, fix it in the same change.

## Project

mqtt2influxdb is a bridge written in Python: it subscribes to MQTT topics, takes values out of
the messages and writes them to InfluxDB 3, 2 or 1.8+. It runs unattended on IoT gateways, some of
them small, so it must survive any message and stay light.

[sinqtt](https://github.com/hardwario/sinqtt) is the Rust version and reads the same
configuration files. Keep the format compatible with it and with existing installations.

Data flow: MQTT callback → `_parse_message` → `_process_point` for each matching point →
`PointWriter` queue → writer thread → InfluxDB. With HTTP forwarding also `_forward_http` →
`HttpForwarder` queue → forwarder thread → HTTP server.

## Layout

| Path | Contents |
|------|----------|
| `mqtt2influxdb/cli.py` | Command line (click), logging, retry loop of the daemon mode |
| `mqtt2influxdb/config.py` | Configuration models and validation (pydantic), `${VAR}` expansion |
| `mqtt2influxdb/mqtt2influxdb.py` | MQTT connection, message parsing, building points, shutdown |
| `mqtt2influxdb/expr.py` | Cached parsing of JSONPaths and expressions |
| `mqtt2influxdb/influxdb.py` | Minimal InfluxDB client: line protocol and the HTTP request |
| `mqtt2influxdb/writer.py` | Background thread that writes points to InfluxDB in batches |
| `mqtt2influxdb/forwarder.py` | Background thread that sends data to the HTTP server |
| `tests/` | Tests, with shared fixtures in `conftest.py` |
| `config-template.yml` | Example configuration with every option explained |
| `config-tower.yml` | Example configuration for HARDWARIO TOWER |

## Commands

Use `uv` for everything: `uv add` and `uv remove` for dependencies, never `pip` or manual edits
of `uv.lock`.

```bash
uv sync
uv run pytest
uv run mqtt2influxdb -c config-tower.yml --test
uv run --isolated --locked --python 3.10 pytest                               # oldest Python
```

CI runs the tests with the locked dependencies on Python 3.10 to 3.14. All versions must pass
before merging.

## Code rules

- Support every Python version from `requires-python` and the lowest dependency versions in
  `pyproject.toml`.
- Never parse a JSONPath or an expression for each message. Use `parse_jsonpath` and
  `parse_expression` from `expr.py`, which cache the result.
- Never write to InfluxDB or send an HTTP request from the MQTT callback. Give the data to
  `PointWriter.put()` or `HttpForwarder.put()`.
- Never log tokens or passwords. Log an incoming message by its topic and size, not its content.
- A new configuration option needs validation in `config.py`, tests, and documentation in
  `README.md` and `config-template.yml`. Models reject unknown keys.
- Comments explain why, not what.

## Behaviour that must not regress

Each of these fixed a real bug and is covered by tests:

- No message may stop the bridge. An exception that leaves `_on_mqtt_message` ends the MQTT
  loop, so errors are caught and logged there. Known offenders: `{"timestamp": 1e300}`, very
  long numbers and very deep nesting.
- A payload that is not JSON is used as a string.
- InfluxDB refuses a whole request because of one wrong point. `PointWriter` splits a refused
  batch until only the wrong points are lost. It does so only for the statuses in
  `REJECTED_STATUSES`.
- Points are kept while InfluxDB is unavailable: after a network error, 408, 429 or 5xx. Other
  errors, such as a wrong token, are not repeated. A point that fails every time must not block
  the others, so failed points go to the end of the queue and the next request is smaller.
- During an outage, `PointWriter.put()` never blocks the MQTT callback. When the queue reaches
  `MAX_QUEUED_SIZE`, the oldest points are dropped and their number is logged.
- A point with text that cannot be encoded, such as `"\ud83d"` in JSON, is refused before it is
  queued. In a batch it would fail all the other points.
- InfluxDB 3 Core confirms a write only when it saves its log, by default once per second.
  Writing points one by one therefore limits the bridge to about one point per second.
- SIGTERM and SIGINT write the queued points and exit with code 0, also in daemon mode.
  `PointWriter` uses `SimpleQueue` and no locks, because `close()` runs in a signal handler.
- A slow HTTP server must not delay MQTT messages and points. `HttpForwarder` sends the requests
  in the order of the messages and never repeats them, because the server could process the same
  data twice. At shutdown, the points are written first.
- In an expression, only the JSONPaths are converted to variables, so that field names such as
  `temp_c` and numbers such as `1.8` keep working.
- TLS is on when `cafile` or `certfile` is set, and the server certificate is always verified.
- An empty optional value, such as `${VAR:}`, means that the option is not set.
- `find_problems` reports a value only if it can never work. A normal start logs the problems as
  warnings and continues, so that an upgrade does not stop an existing installation. Only
  `--test` fails.
- `influxdb.host` works with and without `http://` or `https://` and with a slash at the end.
  `influxdb.port` is used every time, unless the host contains a port.

## Known limits

- Points wait in memory until they are written, so a crash or `kill -9` loses them. A shutdown
  during an outage makes one more attempt and then loses them too.
- HTTP requests are sent one by one, so a server that does not answer allows only one per
  `HTTP_TIMEOUT`. When the queue is full, the oldest are dropped and their number is logged.
- `--test` cannot know what a payload contains, so it does not find a typo after `$.payload`.

## Dependencies

- Raise a lower bound in `pyproject.toml` only when the code needs it. Keep `uv.lock` on the
  latest releases with `uv lock --upgrade`.
- Do not bring back `influxdb3-python`. It needs pyarrow, which takes over 100 MB and has no
  wheels for small devices ([#34](https://github.com/hardwario/mqtt2influxdb/issues/34)).
  `mqtt2influxdb/influxdb.py` does the writing and gives the same line protocol.
- The project is MIT-licensed. Do not add copyleft dependencies such as GPL or AGPL.
- Before using a library API, check its documentation for the version in `uv.lock` instead of
  relying on memory.

## Testing

- Add tests for new behaviour, and a regression test for every bug fix.
- The `direct_writes` fixture writes each point and sends each HTTP request immediately, so a
  test does not depend on the threads. The threads are tested in `tests/test_writer.py` and
  `tests/test_forwarder.py`.
- Mocks do not show how InfluxDB behaves. After a change to parsing or writing, also try the
  bridge with a real broker and database. With the configuration from "Quick Start" in
  `README.md` saved as `/tmp/config.yml`, run each of the first three commands in its own
  terminal:

```bash
mosquitto -p 1883
influxdb3 serve --node-id dev --object-store memory --without-auth --http-bind 127.0.0.1:8181
uv run mqtt2influxdb -c /tmp/config.yml --debug
mosquitto_pub -t sensors/s1/temperature -m 22.5
influxdb3 query --host http://127.0.0.1:8181 --database your-bucket "SELECT * FROM temperature"
```

## Commits, pull requests and releases

- Use Conventional Commits (`feat:`, `fix:`, `perf:`, `docs:`, `test:`, `build:`, `ci:`,
  `chore:`). Work on a branch and open a pull request to `main`; it is merged by rebase.
- Release notes are generated from the titles of the merged pull requests, so write them for
  users.
- To release, set the version in `pyproject.toml` and `mqtt2influxdb/__init__.py`, run `uv lock`,
  merge, and push the tag `vx.y.z` from `main`. The publish workflow checks that all three files
  match the tag, creates the GitHub release and uploads the package to PyPI. A version on PyPI
  cannot be replaced, only followed by a new one.
- Never commit secrets. Example configurations use placeholders or environment variables.
- Do not commit tool-specific agent files, such as `CLAUDE.md` or `.claude/`. This file holds the
  shared instructions for all agents.
