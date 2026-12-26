"""Unit tests for the InfluxDB client."""

import gzip
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread
from time import sleep
from urllib.parse import parse_qs, urlsplit

import pytest
import urllib3

from mqtt2influxdb import influxdb as influxdb_module
from mqtt2influxdb.influxdb import InfluxDBClient, InfluxDBError, Point

TIME = datetime(2026, 12, 26, 17, 2, 14, 123456, tzinfo=timezone.utc)
NAN = float("nan")
INF = float("inf")


def to_line(measurement, tags, fields, time=TIME):
    """Build a point and return its line protocol."""
    point = Point(measurement)
    if time is not None:
        point.time(time)
    for key, value in tags.items():
        point.tag(key, value)
    for key, value in fields.items():
        point.field(key, value)
    return point.to_line_protocol()


class TestPoint:
    """Tests for the line protocol. The expected lines are from influxdb3-python 0.21.0."""

    @pytest.mark.parametrize(
        "value, expected",
        [
            (22.5, "22.5"),
            (22.0, "22"),
            (-0.0, "-0"),
            (1e-7, "1e-07"),
            (1e22, "1e+22"),
            (22, "22i"),
            (True, "true"),
            (False, "false"),
            ("", '""'),
            ("a, b=c", '"a, b=c"'),
            ('say "hi" \\ bye', '"say \\"hi\\" \\\\ bye"'),
            ("two\nlines", '"two\nlines"'),
        ],
    )
    def test_field_types(self, value, expected):
        """Test each type of a field value."""
        assert to_line("m", {}, {"v": value}) == f"m v={expected} 1798304534123456000"

    @pytest.mark.parametrize(
        "measurement, tags, fields, expected",
        [
            ("m", {"z": "1", "a": "2"}, {"z": 1, "a": 2}, "m,a=2,z=1 a=2i,z=1i"),
            (
                "my m,x=1",
                {"k ,=": "v ,="},
                {"f ,=": 1},
                r"my\ m\,x=1,k\ \,\==v\ \,\= f\ \,\==1i",
            ),
            ("m\n", {"k": "a\tb\r\n"}, {"v": 1}, r"m\n,k=a\tb\r\n v=1i"),
            ("m", {"k": "C:\\"}, {"v": 1}, "m,k=C:\\  v=1i"),
            ("m", {"k": "", "n": None}, {"v": 1}, "m v=1i"),
            ("teplota", {"místo": "kuchyň"}, {"č": "ž"}, 'teplota,místo=kuchyň č="ž"'),
            ("m", {}, {"v": 1, "n": NAN, "i": INF, "x": None}, "m v=1i"),
        ],
    )
    def test_names_and_escaping(self, measurement, tags, fields, expected):
        """Test the order and escaping of names, tags and fields."""
        line = to_line(measurement, tags, fields)
        assert line == f"{expected} 1798304534123456000"

    @pytest.mark.parametrize("fields", [{}, {"v": NAN}, {"v": -INF}])
    def test_no_valid_field(self, fields):
        """Test a point without a value to store gives an empty line."""
        assert to_line("m", {"k": "v"}, fields) == ""

    @pytest.mark.parametrize(
        "time, expected",
        [
            (None, "m v=1i"),
            (
                TIME.astimezone(timezone(timedelta(hours=1))),
                "m v=1i 1798304534123456000",
            ),
            (datetime(1969, 12, 31, 23, 59, 59, 999999, timezone.utc), "m v=1i -1000"),
        ],
    )
    def test_time(self, time, expected):
        """Test the time is in nanoseconds since the epoch."""
        assert to_line("m", {}, {"v": 1}, time) == expected

    @pytest.mark.parametrize("value", [[1, 2], {"a": 1}])
    def test_unsupported_type(self, value):
        """Test a list or an object is refused."""
        with pytest.raises(ValueError, match="Field v has an unsupported type"):
            to_line("m", {}, {"v": value})

    def test_comment(self):
        """Test a point that InfluxDB would skip as a comment is refused."""
        with pytest.raises(ValueError, match="Measurement name starts with #: #m"):
            to_line("#m", {}, {"v": 1})


class Handler(BaseHTTPRequestHandler):
    """Saves requests and replies with the prepared response."""

    def do_POST(self):
        """Handle a write."""
        body = self.rfile.read(int(self.headers["Content-Length"]))
        self.server.requests.append((self.path, self.headers, body))
        status, text, headers, delay = self.server.reply
        sleep(delay)
        self.send_response(status)
        for name, value in headers.items():
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(text)))
        self.end_headers()
        self.wfile.write(text)

    def log_message(self, *args):
        """Keep the test output clean."""


@pytest.fixture
def server():
    """HTTP server in place of InfluxDB."""
    server = HTTPServer(("127.0.0.1", 0), Handler)
    server.requests = []
    server.reply = (204, b"", {}, 0)
    thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
    thread.start()
    yield server
    server.shutdown()
    thread.join()
    server.server_close()


@pytest.fixture
def make_client(server):
    """Factory of clients connected to the server."""
    clients = []

    def make(**kwargs):
        client = InfluxDBClient(
            host=f"http://127.0.0.1:{server.server_port}",
            token="secret",
            org="my org",
            database="default",
            **kwargs,
        )
        clients.append(client)
        return client

    yield make
    for client in clients:
        client.close()


class TestInfluxDBClient:
    """Tests for the write request."""

    def test_write(self, server, make_client):
        """Test all lines are sent in one request."""
        make_client().write(["m v=1i 1", 'm v="ž" 2'], database="a&b")

        [(path, headers, body)] = server.requests
        url = urlsplit(path)
        assert url.path == "/api/v2/write"
        assert parse_qs(url.query) == {
            "org": ["my org"],
            "bucket": ["a&b"],
            "precision": ["ns"],
        }
        assert headers["Authorization"] == "Token secret"
        assert "Content-Encoding" not in headers
        assert body == 'm v=1i 1\nm v="ž" 2'.encode()

    def test_default_database(self, server, make_client):
        """Test the bucket from the configuration is used."""
        make_client().write(["m v=1i"])
        assert "bucket=default" in server.requests[0][0]

    @pytest.mark.parametrize("path", ["/", "/:443", "/influx:443"])
    def test_path_in_host_is_ignored(self, server, path):
        """Test a host with a slash at the end works."""
        host = f"http://127.0.0.1:{server.server_port}{path}"
        client = InfluxDBClient(host, "secret", "org", "db")
        client.write(["m v=1i"])
        client.close()
        assert server.requests[0][0].startswith("/api/v2/write?")

    def test_invalid_host(self):
        """Test a wrong host is found at the start and not with each write."""
        with pytest.raises(urllib3.exceptions.LocationParseError):
            InfluxDBClient("http://localhost:8086:8181", "secret", "org", "db")

    def test_gzip(self, server, make_client):
        """Test the body is compressed when enabled."""
        make_client(enable_gzip=True).write(["m v=1i 1", "m v=2i 2"])

        [(_, headers, body)] = server.requests
        assert headers["Content-Encoding"] == "gzip"
        assert gzip.decompress(body) == b"m v=1i 1\nm v=2i 2"

    @pytest.mark.parametrize("status", [400, 401, 413, 422, 500, 503])
    def test_refused_write(self, server, make_client, status):
        """Test the error has the status, which the writer needs, and the reason."""
        server.reply = (status, b'{"error": "wrong type"}\n', {}, 0)

        with pytest.raises(InfluxDBError) as error:
            make_client().write(["m v=1i"])

        assert error.value.status == status
        assert str(error.value) == f'HTTP {status}: {{"error": "wrong type"}}'
        assert len(server.requests) == 1

    def test_error_is_one_short_line(self, server, make_client):
        """Test a page from a proxy does not fill the log."""
        page = b"<html>\r\n<h1>Bad  Gateway</h1>\n" + b"x" * 5000
        server.reply = (502, page, {}, 0)

        with pytest.raises(InfluxDBError) as error:
            make_client().write(["m v=1i"])

        message = str(error.value)
        assert message.startswith("HTTP 502: <html> <h1>Bad Gateway</h1> xxx")
        assert len(message) == len("HTTP 502: ") + 500

    def test_redirect_is_an_error(self, server, make_client):
        """Test points are not lost silently behind a redirect."""
        server.reply = (302, b"", {"Location": "/login"}, 0)

        with pytest.raises(InfluxDBError) as error:
            make_client().write(["m v=1i"])

        assert error.value.status == 302
        assert len(server.requests) == 1

    def test_timeout(self, server, make_client, monkeypatch):
        """Test a server that does not respond does not block the writer."""
        monkeypatch.setattr(influxdb_module, "WRITE_TIMEOUT", 0.05)
        server.reply = (204, b"", {}, 0.3)

        with pytest.raises(urllib3.exceptions.TimeoutError):
            make_client().write(["m v=1i"])

    def test_unavailable_server(self):
        """Test a refused connection has no status, so a batch is not split."""
        client = InfluxDBClient("http://127.0.0.1:1", "secret", "org", "db")

        with pytest.raises(urllib3.exceptions.HTTPError) as error:
            client.write(["m v=1i"])

        assert not hasattr(error.value, "status")
        assert "secret" not in str(error.value)
