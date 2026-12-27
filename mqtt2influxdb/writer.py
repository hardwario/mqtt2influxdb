"""Background writing of points to InfluxDB."""

import logging
import sys
from collections import defaultdict
from queue import Empty, SimpleQueue
from threading import Event, Thread
from time import sleep

from urllib3.exceptions import HTTPError

MAX_BATCH_POINTS = 5_000
MAX_QUEUED_SIZE = 25_000_000  # bytes of memory, about 100,000 usual points
POINT_OVERHEAD = 70  # bytes that a queued point takes in addition to its line
MAX_RETRY_DELAY = 30  # seconds
CLOSE_TIMEOUT = 10  # seconds

# HTTP statuses that mean the data is wrong or too large, not that InfluxDB is down
REJECTED_STATUSES = frozenset({400, 413, 422})


class PointWriter:
    """Writes points in a thread, so that MQTT messages do not wait for InfluxDB.

    InfluxDB 3 Core confirms a write when it saves the data, by default once per
    second. Points that arrive during one write are sent together in the next one.

    When InfluxDB is unavailable, the points wait in memory and are sent later. Each
    has its own time, so neither the order nor writing it twice matters.
    """

    def __init__(self, client) -> None:
        self._client = client
        # Holds (bucket, line protocol), or None to stop the thread. The put() of
        # SimpleQueue can be called from a signal handler, unlike the one of Queue.
        self._queue: SimpleQueue[tuple[str, str] | None] = SimpleQueue()
        # A signal handler could wait forever for a lock, so there is none. Instead,
        # each of these numbers is changed by one thread only.
        self._size_added = 0
        self._lost = 0
        self._size_done = 0
        self._lost_logged = 0
        self._available = True
        self._error: Exception | None = None
        self._batch_points = MAX_BATCH_POINTS
        self._retry_delay = 1
        self._closing = Event()
        self._closed = False
        self._thread = Thread(target=self._run, name="influxdb-writer", daemon=True)

    def start(self) -> None:
        """Start the writing thread."""
        self._thread.start()

    def put(self, bucket: str, line: str) -> None:
        """Queue a point for writing.

        If the queue is full, it waits for a slow InfluxDB. When InfluxDB is
        unavailable, it drops the oldest points instead, so that MQTT keeps working.
        """
        size = _get_size(line)
        while 0 < self._queued_size() and self._queued_size() + size > MAX_QUEUED_SIZE:
            if self._available:
                sleep(0.1)
                continue
            try:
                _, oldest = self._queue.get_nowait()
            except Empty:
                break
            self._size_added -= _get_size(oldest)
            self._lost += 1
        self._size_added += size
        self._queue.put((bucket, line))

    def close(self) -> None:
        """Write the queued points and stop the thread."""
        self._closing.set()
        self._queue.put(None)
        self._thread.join(CLOSE_TIMEOUT)
        if self._thread.is_alive():
            logging.warning(
                "InfluxDB did not accept all points in %d seconds, some are lost",
                CLOSE_TIMEOUT,
            )

    def _queued_size(self) -> int:
        return self._size_added - self._size_done

    def _run(self) -> None:
        while self._write_queued():
            pass

    def _write_queued(self) -> bool:
        """Wait for a point and write it with others in the queue.

        Returns:
            False if the writer was closed and has nothing more to write.
        """
        points = self._take_points()
        batches = defaultdict(list)
        for bucket, line in points:
            batches[bucket].append(line)

        failed = []
        for bucket, lines in batches.items():
            failed += [(bucket, line) for line in self._write(bucket, lines)]

        self._size_done += sum(_get_size(line) for _, line in points)
        self._size_done -= sum(_get_size(line) for _, line in failed)
        if failed:
            self._handle_outage(points, failed)
        elif points:
            if not self._available:
                logging.info("InfluxDB is available again")
            self._available = True
            self._retry_delay = 1
            self._batch_points = min(self._batch_points * 2, MAX_BATCH_POINTS)

        if self._lost > self._lost_logged:
            logging.error(
                "Too many points are waiting for InfluxDB, the %d oldest are lost",
                self._lost - self._lost_logged,
            )
            self._lost_logged = self._lost
        return not (self._closed and self._queue.empty())

    def _take_points(self) -> list[tuple[str, str]]:
        """Wait for a point and take it from the queue with others for one request."""
        limit = MAX_BATCH_POINTS if self._closing.is_set() else self._batch_points
        points = []
        while len(points) < limit:
            try:
                item = self._queue.get(block=not points and not self._closed)
            except Empty:
                break
            if item is None:
                self._closed = True
            else:
                points.append(item)
        return points

    def _handle_outage(self, points: list, failed: list) -> None:
        """Return the failed points to the queue and wait before the next attempt."""
        self._available = False
        if self._closing.is_set():
            lost = len(failed)
            while not self._queue.empty():
                lost += self._queue.get() is not None
            self._closed = True
            logging.error(
                "InfluxDB is unavailable, %d points are lost: %s: %s",
                lost,
                type(self._error).__name__,
                self._error,
            )
            return

        # Other points go first and in a smaller request, because the problem can also
        # be in the data, such as a request too long for a slow connection
        for item in failed:
            self._queue.put(item)
        logging.warning(
            "InfluxDB is unavailable, %d points are waiting: %s: %s",
            self._queue.qsize(),
            type(self._error).__name__,
            self._error,
        )
        self._batch_points = max(len(points) // 2, 1)
        self._closing.wait(self._retry_delay)
        self._retry_delay = min(self._retry_delay * 2, MAX_RETRY_DELAY)

    def _write(self, bucket: str, lines: list[str]) -> list[str]:
        """Write the lines in one request, or in more if some of them are wrong.

        Returns:
            The lines to write later, because InfluxDB is unavailable.
        """
        try:
            self._client.write(lines, database=bucket)
            logging.debug("Wrote to InfluxDB (%d points): %s", len(lines), bucket)
        except Exception as e:
            if len(lines) > 1 and getattr(e, "status", None) in REJECTED_STATUSES:
                # One wrong point rejects the whole request, so look for it
                middle = len(lines) // 2
                return self._write(bucket, lines[:middle]) + self._write(
                    bucket, lines[middle:]
                )
            if _is_temporary(e):
                self._error = e
                return lines
            logging.error(
                "Failed to write to InfluxDB (%d points): %s: %s",
                len(lines),
                type(e).__name__,
                e,
            )
        return []


def _get_size(line: str) -> int:
    """Return how much memory a queued point takes."""
    return sys.getsizeof(line) + POINT_OVERHEAD


def _is_temporary(error: Exception) -> bool:
    """Return whether the same request can succeed later."""
    status = getattr(error, "status", None)
    if status is None:
        # Others, such as a token with a line break, would fail every time
        return isinstance(error, (HTTPError, OSError))
    return status in (408, 429) or status >= 500
