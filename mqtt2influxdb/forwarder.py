"""Background forwarding of data to an HTTP server."""

import logging
import sys
from queue import Empty, SimpleQueue
from threading import Thread

import requests
from requests.auth import HTTPBasicAuth
from requests.exceptions import RequestException

from .config import HttpConfig

HTTP_TIMEOUT = 10  # seconds
MAX_QUEUED_SIZE = 10_000_000  # bytes of memory, about 10,000 usual requests
REQUEST_OVERHEAD = 700  # bytes that a queued request takes in addition to its text
CLOSE_TIMEOUT = 5  # seconds


class HttpForwarder:
    """Sends data in a thread, so that MQTT messages do not wait for the HTTP server.

    The requests are sent one by one, in the order of the messages. A failed one is
    not repeated, because the server could process the same data twice.
    """

    def __init__(self, config: HttpConfig) -> None:
        self._config = config
        # Holds (data, size), or None to stop the thread. The put() of SimpleQueue can
        # be called from a signal handler, unlike the one of Queue.
        self._queue: SimpleQueue[tuple[dict, int] | None] = SimpleQueue()
        # A signal handler could wait forever for a lock, so there is none. Instead,
        # each of these numbers is changed by one thread only.
        self._size_added = 0
        self._lost = 0
        self._size_done = 0
        self._lost_logged = 0
        self._thread = Thread(target=self._run, name="http-forwarder", daemon=True)

    def start(self) -> None:
        """Start the sending thread."""
        self._thread.start()

    def put(self, data: dict) -> None:
        """Queue data for sending. If the queue is full, drop the oldest data."""
        size = sys.getsizeof(str(data)) + REQUEST_OVERHEAD
        while self._size_added - self._size_done + size > MAX_QUEUED_SIZE:
            try:
                _, oldest_size = self._queue.get_nowait()
            except Empty:
                break  # Data larger than the whole queue
            self._size_added -= oldest_size
            self._lost += 1
        self._size_added += size
        self._queue.put((data, size))

    def close(self) -> None:
        """Send the queued data and stop the thread."""
        self._queue.put(None)
        self._thread.join(CLOSE_TIMEOUT)
        if self._thread.is_alive():
            # The request in progress, those dropped during it, and those in the queue
            lost = 1 + self._lost - self._lost_logged
            try:
                while True:
                    lost += self._queue.get_nowait() is not None
            except Empty:
                self._queue.put(None)
            logging.error(
                "HTTP server did not accept all requests in %d seconds, %d are lost",
                CLOSE_TIMEOUT,
                lost,
            )

    def _run(self) -> None:
        while item := self._queue.get():
            data, size = item
            self._size_done += size
            try:
                self._send(data)
            except Exception:
                # An exception leaving this loop would stop the forwarding
                logging.exception("HTTP forward failed")
            if self._lost > self._lost_logged:
                logging.error(
                    "Too many requests are waiting for the HTTP server, "
                    "the %d oldest are lost",
                    self._lost - self._lost_logged,
                )
                self._lost_logged = self._lost

    def _send(self, data: dict) -> None:
        """Send data in one HTTP request."""
        config = self._config
        # Method is validated at config time, so this should always succeed
        method = getattr(requests, config.action.lower())

        auth = None
        if config.username:
            auth = HTTPBasicAuth(config.username, config.password)

        try:
            response = method(
                url=config.destination,
                data=data,
                auth=auth,
                timeout=HTTP_TIMEOUT,
            )
            response.raise_for_status()
            logging.debug(
                "HTTP forward to %s (status: %d)",
                config.destination,
                response.status_code,
            )
        except requests.Timeout:
            logging.error(
                "HTTP forward timeout after %ds: %s",
                HTTP_TIMEOUT,
                config.destination,
            )
        except requests.ConnectionError as e:
            logging.error(
                "HTTP forward connection error: %s: %s",
                config.destination,
                e,
            )
        except requests.HTTPError as e:
            logging.error(
                "HTTP forward failed (status %d): %s",
                # A Response with an error status is falsy
                e.response.status_code if e.response is not None else 0,
                config.destination,
            )
        except RequestException as e:
            logging.error("HTTP forward failed: %s: %s", type(e).__name__, e)
