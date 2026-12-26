"""Minimal client that writes points to InfluxDB.

It sends line protocol to /api/v2/write, which InfluxDB 3, 2.x and 1.8 accept. The official
influxdb3-python also queries, so it needs pyarrow, which is too large for small devices.
"""

import gzip
import math
from datetime import datetime, timedelta, timezone
from urllib.parse import urlencode

import urllib3

WRITE_TIMEOUT = 10  # seconds
MAX_ERROR_LENGTH = 500  # characters

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)

_WHITESPACE = {"\n": r"\n", "\t": r"\t", "\r": r"\r"}
_ESCAPE_MEASUREMENT = str.maketrans({",": r"\,", " ": r"\ ", **_WHITESPACE})
_ESCAPE_KEY = str.maketrans({",": r"\,", "=": r"\=", " ": r"\ ", **_WHITESPACE})
_ESCAPE_STRING = str.maketrans({'"': r"\"", "\\": r"\\"})


class InfluxDBError(Exception):
    """InfluxDB refused a write."""

    def __init__(self, status: int, message: str) -> None:
        super().__init__(f"HTTP {status}: {message}")
        self.status = status


class InfluxDBClient:
    """Writes line protocol to InfluxDB over HTTP."""

    def __init__(
        self, host: str, token: str, org: str, database: str, enable_gzip: bool = False
    ) -> None:
        # A path in the host is ignored, for example in https://example.com/:443
        url = urllib3.util.parse_url(host)
        self._url = f"{url.scheme}://{url.netloc}/api/v2/write"
        self._org = org
        self._database = database
        self._headers = {
            "Authorization": f"Token {token}",
            "Content-Type": "text/plain; charset=utf-8",
        }
        self._enable_gzip = enable_gzip
        if enable_gzip:
            self._headers["Content-Encoding"] = "gzip"
        # Certificates are verified against the CA certificates of the system
        self._http = urllib3.PoolManager(retries=False)

    def write(self, lines: list[str], database: str | None = None) -> None:
        """Write the lines in one request.

        Raises:
            InfluxDBError: If InfluxDB refuses the write.
        """
        query = urlencode(
            {
                "org": self._org,
                "bucket": database or self._database,
                "precision": "ns",
            }
        )
        body = "\n".join(lines).encode("utf-8")
        if self._enable_gzip:
            body = gzip.compress(body)

        response = self._http.request(
            "POST",
            f"{self._url}?{query}",
            body=body,
            headers=self._headers,
            timeout=urllib3.Timeout(total=WRITE_TIMEOUT),
            redirect=False,
        )
        if not 200 <= response.status < 300:
            # A proxy can reply with a whole HTML page, so keep the log line short
            text = " ".join(response.data.decode("utf-8", "replace").split())
            message = text[:MAX_ERROR_LENGTH] or response.reason or ""
            raise InfluxDBError(response.status, message)

    def close(self) -> None:
        """Close the connections."""
        self._http.clear()


class Point:
    """One measurement with its time, tags and fields."""

    def __init__(self, measurement) -> None:
        self._measurement = measurement
        self._time: datetime | None = None
        self._tags = {}
        self._fields = {}

    def time(self, time: datetime) -> None:
        """Set the time, which must have a time zone."""
        self._time = time

    def tag(self, key: str, value: str) -> None:
        """Add a tag."""
        self._tags[key] = value

    def field(self, key: str, value) -> None:
        """Add a field."""
        self._fields[key] = value

    def to_line_protocol(self) -> str:
        """Return the point as line protocol, or an empty string if it has no valid field.

        Raises:
            ValueError: If InfluxDB cannot store the measurement name or a field type.
        """
        fields = []
        for key, value in sorted(self._fields.items()):
            formatted = _format_field(key, value)
            if formatted is not None:
                fields.append(f"{_escape_key(key)}={formatted}")
        if not fields:
            return ""

        line = str(self._measurement).translate(_ESCAPE_MEASUREMENT)
        if line.startswith("#"):
            # InfluxDB would skip the line as a comment
            raise ValueError(f"Measurement name starts with #: {line}")
        for key, value in sorted(self._tags.items()):
            if value is None:
                continue
            key = _escape_key(key)
            value = _escape_key(value)
            if value.endswith("\\"):
                # It would escape the separator that follows
                value += " "
            if key and value:
                line += f",{key}={value}"
        line += f" {','.join(fields)}"
        if self._time is not None:
            # Integers only, a float cannot hold the current time in nanoseconds
            line += f" {(self._time - EPOCH) // timedelta(microseconds=1) * 1000}"
        return line


def _escape_key(text) -> str:
    return str(text).translate(_ESCAPE_KEY)


def _format_field(key: str, value) -> str | None:
    """Return the value as line protocol, or None if InfluxDB cannot store it."""
    # bool is also an int, so it goes first
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return f"{value}i"
    if isinstance(value, float):
        return repr(value).removesuffix(".0") if math.isfinite(value) else None
    if isinstance(value, str):
        return f'"{value.translate(_ESCAPE_STRING)}"'
    if value is None:
        return None
    raise ValueError(f"Field {key} has an unsupported type: {type(value).__name__}")
