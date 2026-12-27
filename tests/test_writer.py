"""Unit tests for the background writer."""

from threading import Event, Thread
from time import monotonic
from unittest.mock import MagicMock

import pytest
from urllib3.exceptions import NewConnectionError, ReadTimeoutError

from mqtt2influxdb import writer as writer_module
from mqtt2influxdb.influxdb import InfluxDBError
from mqtt2influxdb.writer import PointWriter, _get_size


@pytest.fixture
def client():
    """InfluxDB client that rejects a request with any line containing "bad"."""

    def write(lines, database):
        if any("bad" in line for line in lines):
            raise InfluxDBError(400, "invalid column type")
        client.stored += [(database, line) for line in lines]

    client = MagicMock(stored=[])
    client.write.side_effect = write
    return client


@pytest.fixture
def writer(client):
    """Writer with a thread that is not started."""
    return PointWriter(client)


@pytest.fixture
def no_delay(writer, monkeypatch):
    """Make the next attempt immediately."""
    monkeypatch.setattr(writer._closing, "wait", lambda delay: None)


def put_all(writer, *lines, bucket="b"):
    """Queue the lines."""
    for line in lines:
        writer.put(bucket, line)


def test_waiting_points_are_sent_together(writer, client):
    """Test one request is made for all queued points of a bucket."""
    put_all(writer, "1", "2")
    put_all(writer, "3", bucket="other")
    put_all(writer, "4")

    writer._write_queued()

    calls = [(call.args[0], call.kwargs) for call in client.write.call_args_list]
    assert calls == [
        (["1", "2", "4"], {"database": "b"}),
        (["3"], {"database": "other"}),
    ]


def test_batch_size_is_limited(writer, client):
    """Test the rest of a long queue is left for the next request."""
    writer._batch_points = 2
    put_all(writer, "1", "2", "3")

    writer._write_queued()
    assert client.stored == [("b", "1"), ("b", "2")]
    writer._write_queued()
    assert client.stored[2:] == [("b", "3")]


def test_wrong_points_do_not_block_others(writer, client, caplog):
    """Test only the rejected points are lost."""
    lines = [f"bad{i}" if i in (0, 41, 99) else f"ok{i}" for i in range(100)]
    put_all(writer, *lines)

    writer._write_queued()

    assert [line for _, line in client.stored] == [x for x in lines if "ok" in x]
    assert caplog.text.count("Failed to write to InfluxDB (1 points)") == 3


@pytest.mark.parametrize(
    "error",
    [
        ConnectionError("refused"),
        TimeoutError("timed out"),
        NewConnectionError(None, "refused"),
        ReadTimeoutError(None, None, "timed out"),
        InfluxDBError(408, "timeout"),
        InfluxDBError(429, "too many requests"),
        InfluxDBError(500, "internal error"),
        InfluxDBError(503, "unavailable"),
    ],
)
def test_points_wait_for_unavailable_server(writer, client, no_delay, caplog, error):
    """Test points are kept during an outage and one request is made at a time."""
    write = client.write.side_effect
    client.write.side_effect = error
    put_all(writer, "1", "2")
    put_all(writer, "3", bucket="other")

    assert writer._write_queued()
    assert client.write.call_count == 2  # one for each bucket
    assert "InfluxDB is unavailable, 3 points are waiting" in caplog.text
    assert type(error).__name__ in caplog.text

    client.write.side_effect = write
    while not writer._queue.empty():
        writer._write_queued()

    assert sorted(client.stored) == [("b", "1"), ("b", "2"), ("other", "3")]
    assert writer._queued_size() == 0
    assert "ERROR" not in caplog.text


@pytest.mark.parametrize(
    "error",
    [
        InfluxDBError(302, "login"),
        InfluxDBError(401, "wrong token"),
        InfluxDBError(404, "no bucket"),
        ValueError("Invalid header value"),
    ],
)
def test_permanent_error_is_not_repeated(writer, client, caplog, error):
    """Test points are not kept when the next attempt would fail as well."""
    client.write.side_effect = error
    put_all(writer, "1", "2", "3")

    writer._write_queued()

    client.write.assert_called_once()
    assert writer._queue.empty()
    assert writer._queued_size() == 0
    assert "Failed to write to InfluxDB (3 points)" in caplog.text


def test_failing_point_does_not_block_others(writer, client, no_delay):
    """Test the others are stored when the server always fails on one point."""

    def write(lines, database):
        if "slow" in lines:
            raise ReadTimeoutError(None, None, "timed out")
        client.stored += lines

    client.write.side_effect = write
    lines = [str(i) for i in range(100)]
    put_all(writer, *lines[:40], "slow", *lines[40:])

    for _ in range(40):
        writer._write_queued()

    assert sorted(client.stored) == sorted(lines)
    assert writer._queue.qsize() == 1


def test_large_request_is_reduced(writer, client, no_delay):
    """Test points are stored when only a part of them can be sent in time."""

    def write(lines, database):
        if len(lines) > 100:
            raise ReadTimeoutError(None, None, "timed out")
        client.stored += lines

    client.write.side_effect = write
    lines = [str(i) for i in range(1000)]
    put_all(writer, *lines)

    for _ in range(40):
        if not writer._queue.empty():
            writer._write_queued()

    assert sorted(client.stored) == sorted(lines)


def test_retry_delay_grows(writer, client, monkeypatch):
    """Test an unavailable server is not flooded and the delay is reset later."""
    write = client.write.side_effect
    client.write.side_effect = ConnectionError("refused")
    delays = []
    monkeypatch.setattr(writer._closing, "wait", delays.append)
    put_all(writer, "1")

    for _ in range(7):
        writer._write_queued()
    assert delays == [1, 2, 4, 8, 16, 30, 30]

    client.write.side_effect = write
    writer._write_queued()
    client.write.side_effect = ConnectionError("refused")
    put_all(writer, "2")
    writer._write_queued()
    assert delays[7:] == [1]


def test_oldest_points_are_dropped_in_outage(
    writer, client, no_delay, monkeypatch, caplog
):
    """Test the memory use is limited and MQTT is not blocked during an outage."""
    caplog.set_level("INFO")
    monkeypatch.setattr(writer_module, "MAX_QUEUED_SIZE", 5 * _get_size("00"))
    write = client.write.side_effect
    client.write.side_effect = ConnectionError("refused")
    put_all(writer, "00")
    writer._write_queued()

    put_all(writer, *(f"{i:02}" for i in range(1, 12)))
    writer._write_queued()
    assert "7 oldest are lost" in caplog.text

    client.write.side_effect = write
    while not writer._queue.empty():
        writer._write_queued()
    assert sorted(line for _, line in client.stored) == ["07", "08", "09", "10", "11"]
    assert writer._queued_size() == 0
    # Each event is logged once
    assert caplog.text.count("oldest are lost") == 1
    assert caplog.text.count("InfluxDB is available again") == 1


def test_put_during_attempt_in_outage(writer, client, no_delay, monkeypatch):
    """Test MQTT is not blocked when all queued points are just being sent."""
    monkeypatch.setattr(writer_module, "MAX_QUEUED_SIZE", _get_size("1"))
    client.write.side_effect = ConnectionError("refused")
    put_all(writer, "1")
    writer._write_queued()

    def write(lines, database):
        put_all(writer, "2")
        client.stored += lines

    client.write.side_effect = write
    writer._write_queued()

    assert client.stored == ["1"]
    assert writer._queue.qsize() == 1


def test_requests_grow_after_outage(writer, client, no_delay):
    """Test the points from an outage are not sent one by one."""
    write = client.write.side_effect
    client.write.side_effect = ConnectionError("refused")
    put_all(writer, *(str(i) for i in range(100)))
    for _ in range(10):
        writer._write_queued()

    client.write.side_effect = write
    client.write.reset_mock()
    while not writer._queue.empty():
        writer._write_queued()

    assert len(client.stored) == 100
    assert client.write.call_count == 7  # 1, 2, 4, 8, 16, 32 and the rest


def test_point_larger_than_queue(writer, client, monkeypatch):
    """Test a huge point does not wait forever."""
    monkeypatch.setattr(writer_module, "MAX_QUEUED_SIZE", 1)
    put_all(writer, "1")
    writer._write_queued()
    assert client.stored == [("b", "1")]


def test_close_during_outage(writer, client, caplog):
    """Test the shutdown does not wait for the next attempt and reports the loss."""
    failed = Event()

    def write(lines, database):
        failed.set()
        raise ConnectionError("refused")

    client.write.side_effect = write
    writer._retry_delay = 30
    writer.start()
    put_all(writer, "1")
    assert failed.wait(5)
    put_all(writer, "2", "3")

    start = monotonic()
    writer.close()

    assert monotonic() - start < 5
    assert not writer._thread.is_alive()
    assert "InfluxDB is unavailable, 3 points are lost" in caplog.text


def test_close_while_points_return_to_queue(writer, client, no_delay):
    """Test the points are written when they are in the queue after the end mark."""
    write = client.write.side_effect

    def fail(lines, database):
        client.write.side_effect = write
        writer._queue.put(None)
        raise ConnectionError("refused")

    client.write.side_effect = fail
    put_all(writer, "1", "2", "3")

    writer._run()

    assert sorted(line for _, line in client.stored) == ["1", "2", "3"]


def test_close_after_outage_writes_points(writer, client):
    """Test the shutdown makes one more attempt, so nothing is lost if it succeeds."""
    write = client.write.side_effect
    failed = Event()

    def fail(lines, database):
        client.write.side_effect = write
        failed.set()
        raise ConnectionError("refused")

    client.write.side_effect = fail
    writer._retry_delay = 30
    writer.start()
    put_all(writer, "1")
    assert failed.wait(5)
    put_all(writer, *(str(i) for i in range(2, 50)))

    writer.close()

    assert len(client.stored) == 49
    assert not writer._thread.is_alive()


def test_close_writes_queued_points(writer, client):
    """Test points are written before the thread ends."""
    writer.start()
    put_all(writer, *(str(i) for i in range(500)))

    writer.close()

    assert len(client.stored) == 500
    assert not writer._thread.is_alive()


def test_close_does_not_wait_forever(writer, client, monkeypatch, caplog):
    """Test a hanging server does not block the shutdown."""
    monkeypatch.setattr(writer_module, "CLOSE_TIMEOUT", 0.05)
    release = Event()
    client.write.side_effect = lambda *args, **kwargs: release.wait(5)
    writer.start()
    put_all(writer, "1")

    writer.close()
    release.set()

    assert "some are lost" in caplog.text


def test_put_waits_when_queue_is_full(writer, client, monkeypatch):
    """Test no point is dropped when InfluxDB is only slow."""
    monkeypatch.setattr(writer_module, "MAX_QUEUED_SIZE", 1)
    put_all(writer, "1")
    thread = Thread(target=put_all, args=(writer, "2"), daemon=True)
    thread.start()

    thread.join(0.2)
    assert thread.is_alive()
    writer._write_queued()
    thread.join(2)
    writer._write_queued()

    assert [line for _, line in client.stored] == ["1", "2"]
