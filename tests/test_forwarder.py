"""Unit tests for the background HTTP forwarding."""

import base64
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread
from time import monotonic
from unittest.mock import MagicMock, patch
from urllib.parse import parse_qs

import pytest

from mqtt2influxdb import forwarder as forwarder_module
from mqtt2influxdb.config import Config, HttpConfig
from mqtt2influxdb.forwarder import HttpForwarder
from mqtt2influxdb.mqtt2influxdb import Mqtt2InfluxDB


@pytest.fixture
def server():
    """HTTP server that records the requests.

    It answers with server.status, and only when server.ready is set.
    """

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"])).decode()
            server.requests.append((self.command, parse_qs(body), self.headers))
            server.received.set()
            server.ready.wait(10)
            self.send_response(server.status)
            self.send_header("Content-Length", "0")
            self.end_headers()

        do_PUT = do_POST

        def log_message(self, *args):
            pass

    class Server(ThreadingHTTPServer):
        daemon_threads = True

        def handle_error(self, *args):
            """Ignore clients that did not wait for the answer."""

    server = Server(("127.0.0.1", 0), Handler)
    server.requests = []
    server.status = 200
    server.received = Event()
    server.ready = Event()
    server.ready.set()
    Thread(target=server.serve_forever, args=(0.01,), daemon=True).start()
    yield server
    server.ready.set()
    server.shutdown()
    server.server_close()


@pytest.fixture
def config(server):
    """Configuration with the address of the server."""
    return HttpConfig(
        destination=f"http://127.0.0.1:{server.server_port}/api", action="post"
    )


@pytest.fixture
def forwarder(config):
    """Forwarder with a thread that is not started."""
    return HttpForwarder(config)


def values(server):
    """Return the value "n" of each request that the server received."""
    return [int(data["n"][0]) for _, data, _ in server.requests]


def test_data_is_sent_in_order(forwarder, server):
    """Test each data makes one request, and close() waits for all of them."""
    forwarder.start()
    for n in range(20):
        forwarder.put({"n": n})
    forwarder.close()

    assert values(server) == list(range(20))
    assert not forwarder._thread.is_alive()


def test_request(server):
    """Test the method, login and form data of a request."""
    forwarder = HttpForwarder(
        HttpConfig(
            destination=f"http://127.0.0.1:{server.server_port}/api",
            action="PUT",
            username="user",
            password="pass",
        )
    )
    forwarder.start()
    forwarder.put({"temp": 22.5, "room": "kuchyně & co", "list": [1, 2]})
    forwarder.close()

    [(method, data, headers)] = server.requests
    assert method == "PUT"
    assert data == {"temp": ["22.5"], "room": ["kuchyně & co"], "list": ["1", "2"]}
    assert headers["Content-Type"] == "application/x-www-form-urlencoded"
    login = base64.b64encode(b"user:pass").decode()
    assert headers["Authorization"] == f"Basic {login}"


def test_failed_request_is_not_repeated(forwarder, server, caplog):
    """Test an error is logged and the next data is sent."""
    server.status = 503
    forwarder.start()
    forwarder.put({"n": 1})
    forwarder.put({"n": 2})
    forwarder.close()

    assert values(server) == [1, 2]
    assert caplog.text.count("HTTP forward failed (status 503)") == 2


def test_server_is_not_running(forwarder, server, caplog):
    """Test a refused connection is logged."""
    server.shutdown()
    server.server_close()
    forwarder.start()
    forwarder.put({"n": 1})
    forwarder.close()

    assert caplog.text.count("HTTP forward connection error") == 1


def test_timeout(forwarder, server, caplog, monkeypatch):
    """Test the forwarding continues after a request without an answer."""
    monkeypatch.setattr(forwarder_module, "HTTP_TIMEOUT", 0.2)
    server.ready.clear()
    forwarder.start()
    forwarder.put({"n": 1})
    forwarder.put({"n": 2})
    forwarder.close()

    assert values(server) == [1, 2]
    assert caplog.text.count("HTTP forward timeout") == 2


def test_unexpected_error_does_not_stop_forwarding(forwarder, server, caplog):
    """Test data that cannot be sent, such as a half of an emoji, is skipped."""
    forwarder.start()
    forwarder.put({"n": "\ud83d"})
    forwarder.put({"n": 2})
    forwarder.close()

    assert values(server) == [2]
    assert "UnicodeEncodeError" in caplog.text


def test_full_queue_drops_the_oldest(forwarder, server, caplog, monkeypatch):
    """Test the newest data is kept, and each lost request is logged once."""
    forwarder.put({"n": 100})
    monkeypatch.setattr(forwarder_module, "MAX_QUEUED_SIZE", 3 * forwarder._size_added)
    for n in range(101, 108):
        forwarder.put({"n": n})
    forwarder.start()
    forwarder.close()

    assert values(server) == [105, 106, 107]
    assert caplog.text.count("are lost") == 1
    assert "the 5 oldest are lost" in caplog.text


def test_sent_data_makes_room(forwarder, server, caplog, monkeypatch):
    """Test the limit applies to the waiting data, not to all since the start."""
    forwarder.start()
    for n in range(100, 110):
        server.received.clear()
        if n == 109:
            server.ready.clear()
        forwarder.put({"n": n})
        assert server.received.wait(5)
    # The last request is in progress and there is room for two more
    size = forwarder._size_added // 10
    monkeypatch.setattr(forwarder_module, "MAX_QUEUED_SIZE", 2 * size)
    forwarder.put({"n": 110})
    forwarder.put({"n": 111})
    server.ready.set()
    forwarder.close()

    assert values(server) == list(range(100, 112))
    assert "are lost" not in caplog.text


def test_large_data_fits_in_empty_queue(forwarder, server, monkeypatch):
    """Test data larger than the whole queue is sent."""
    monkeypatch.setattr(forwarder_module, "MAX_QUEUED_SIZE", 1000)
    forwarder.start()
    forwarder.put({"n": 1, "text": "x" * 5000})
    forwarder.close()

    assert values(server) == [1]


def test_large_data_takes_more_room(forwarder):
    """Test the size of the text counts, not only the number of requests."""
    forwarder.put({"text": "x"})
    small = forwarder._size_added
    forwarder.put({"text": "x" * 5000})
    assert forwarder._size_added - small > small + 4900


def test_close_does_not_wait_for_slow_server(forwarder, server, caplog, monkeypatch):
    """Test the shutdown is short, and the lost requests are logged."""
    monkeypatch.setattr(forwarder_module, "CLOSE_TIMEOUT", 0.2)
    server.ready.clear()
    forwarder.start()
    forwarder.put({"n": 0})
    assert server.received.wait(5)
    monkeypatch.setattr(forwarder_module, "MAX_QUEUED_SIZE", 3 * forwarder._size_added)
    for n in range(1, 8):
        forwarder.put({"n": n})

    start = monotonic()
    forwarder.close()
    assert monotonic() - start < 2
    # One in progress, four dropped from the full queue and three in the queue
    assert "8 are lost" in caplog.text

    # In daemon mode the process continues, so the old thread must end
    server.ready.set()
    forwarder._thread.join(5)
    assert not forwarder._thread.is_alive()
    assert values(server) == [0]


class TestBridge:
    """Tests for the bridge with HTTP forwarding."""

    @pytest.fixture
    def bridge(self, minimal_config_dict, config):
        """Bridge with mocked MQTT and InfluxDB clients and a real forwarder."""
        minimal_config_dict["http"] = config.model_dump()
        minimal_config_dict["points"][0]["httpcontent"] = {"n": "$.payload"}
        with patch("mqtt2influxdb.mqtt2influxdb.InfluxDBClient"):
            with patch("mqtt2influxdb.mqtt2influxdb.mqtt.Client"):
                with patch("mqtt2influxdb.mqtt2influxdb.signal.signal"):
                    yield Mqtt2InfluxDB(Config.model_validate(minimal_config_dict))

    def receive(self, bridge, count):
        """Pass MQTT messages with the numbers from 0 to the bridge."""
        for n in range(count):
            message = MagicMock(topic="test/s1/temperature", qos=0)
            message.payload = str(n).encode()
            bridge._on_mqtt_message(None, None, message)

    def test_slow_server_does_not_block_messages(self, bridge, server):
        """Test points are written while the HTTP server does not answer."""
        written = Event()
        lines = []

        def write(new_lines, database):
            lines.extend(new_lines)
            if len(lines) == 50:
                written.set()

        def loop():
            self.receive(bridge, 50)
            assert written.wait(5)
            assert len(values(server)) <= 1
            server.ready.set()

        server.ready.clear()
        bridge._influxdb.write.side_effect = write
        bridge._mqtt.loop_forever.side_effect = loop
        bridge.run()

        # Then all requests are sent before the end
        assert values(server) == list(range(50))

    def test_no_request_without_data(self, bridge, server):
        """Test a message without the wanted values is not forwarded."""
        bridge._points[0].httpcontent = {"n": "$.payload.n"}
        bridge._mqtt.loop_forever.side_effect = lambda: self.receive(bridge, 1)
        bridge.run()

        bridge._influxdb.write.assert_called_once()
        assert server.requests == []

    def test_points_are_written_first_at_shutdown(self, bridge):
        """Test a slow HTTP server does not take the time for writing points."""
        order = []
        bridge._running = True
        bridge._writer = MagicMock()
        bridge._writer.close.side_effect = lambda: order.append("points")
        bridge._forwarder = MagicMock()
        bridge._forwarder.close.side_effect = lambda: order.append("http")

        bridge.stop()

        assert order == ["points", "http"]
