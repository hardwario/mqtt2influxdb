"""Unit tests for the background writer."""

from threading import Event, Thread
from unittest.mock import MagicMock

import pytest

from mqtt2influxdb import writer as writer_module
from mqtt2influxdb.writer import PointWriter


class RejectedError(Exception):
    """Error of the InfluxDB client for data that the server does not accept."""

    status = 400


@pytest.fixture
def client():
    """InfluxDB client that rejects a request with any line containing "bad"."""

    def write(lines, database):
        if any("bad" in line for line in lines):
            raise RejectedError("invalid column type")
        client.stored += [(database, line) for line in lines]

    client = MagicMock(stored=[])
    client.write.side_effect = write
    return client


@pytest.fixture
def writer(client):
    """Writer with a thread that is not started."""
    return PointWriter(client)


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


def test_batch_size_is_limited(writer, client, monkeypatch):
    """Test the rest of a long queue is left for the next request."""
    monkeypatch.setattr(writer_module, "MAX_BATCH_POINTS", 2)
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


def test_unavailable_server_is_asked_once(writer, client, caplog):
    """Test a batch is not split when InfluxDB does not respond."""
    client.write.side_effect = ConnectionError("refused")
    put_all(writer, "1", "2", "3")

    assert writer._write_queued()

    client.write.assert_called_once()
    assert "Failed to write to InfluxDB (3 points): ConnectionError" in caplog.text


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
    """Test the memory use is limited and no point is dropped."""
    monkeypatch.setattr(writer_module, "MAX_QUEUED_POINTS", 1)
    put_all(writer, "1")
    thread = Thread(target=put_all, args=(writer, "2"), daemon=True)
    thread.start()

    thread.join(0.2)
    assert thread.is_alive()
    writer._write_queued()
    thread.join(2)
    writer._write_queued()

    assert [line for _, line in client.stored] == ["1", "2"]
