"""Background writing of points to InfluxDB."""

import logging
from collections import defaultdict
from queue import SimpleQueue
from threading import Thread
from time import sleep

MAX_BATCH_POINTS = 5_000
MAX_QUEUED_POINTS = 10_000
CLOSE_TIMEOUT = 10  # seconds

# HTTP statuses that mean the data is wrong or too large, not that InfluxDB is down
REJECTED_STATUSES = frozenset({400, 413, 422})


class PointWriter:
    """Writes points in a thread, so that MQTT messages do not wait for InfluxDB.

    InfluxDB 3 Core confirms a write when it saves the data, by default once per
    second. Points that arrive during one write are sent together in the next one.
    """

    def __init__(self, client) -> None:
        self._client = client
        # Holds (bucket, line protocol), or None to stop the thread. The put() of
        # SimpleQueue can be called from a signal handler, unlike the one of Queue.
        self._queue: SimpleQueue[tuple[str, str] | None] = SimpleQueue()
        self._thread = Thread(target=self._run, name="influxdb-writer", daemon=True)

    def start(self) -> None:
        """Start the writing thread."""
        self._thread.start()

    def put(self, bucket: str, line: str) -> None:
        """Queue a point for writing. Waits if InfluxDB is too slow."""
        while self._queue.qsize() >= MAX_QUEUED_POINTS:
            sleep(0.1)
        self._queue.put((bucket, line))

    def close(self) -> None:
        """Write the queued points and stop the thread."""
        self._queue.put(None)
        self._thread.join(CLOSE_TIMEOUT)
        if self._thread.is_alive():
            logging.warning(
                "InfluxDB did not accept all points in %d seconds, some are lost",
                CLOSE_TIMEOUT,
            )

    def _run(self) -> None:
        while self._write_queued():
            pass

    def _write_queued(self) -> bool:
        """Wait for a point and write it with all others in the queue.

        Returns:
            False if the writer was closed.
        """
        batches = defaultdict(list)
        item = self._queue.get()
        count = 0
        while item is not None:
            bucket, line = item
            batches[bucket].append(line)
            count += 1
            if count >= MAX_BATCH_POINTS or self._queue.empty():
                break
            item = self._queue.get()

        for bucket, lines in batches.items():
            self._write(bucket, lines)
        return item is not None

    def _write(self, bucket: str, lines: list[str]) -> None:
        try:
            self._client.write(lines, database=bucket)
            logging.debug("Wrote to InfluxDB (%d points): %s", len(lines), bucket)
        except Exception as e:
            if len(lines) > 1 and getattr(e, "status", None) in REJECTED_STATUSES:
                # One wrong point rejects the whole request, so look for it
                middle = len(lines) // 2
                self._write(bucket, lines[:middle])
                self._write(bucket, lines[middle:])
                return
            logging.error(
                "Failed to write to InfluxDB (%d points): %s: %s",
                len(lines),
                type(e).__name__,
                e,
            )
