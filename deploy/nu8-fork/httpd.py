"""The HTTP server the fork host's small web services share."""

from __future__ import annotations

import threading
from http.server import ThreadingHTTPServer


class BoundedHTTPServer(ThreadingHTTPServer):
    """A threading HTTP server that handles at most `max_concurrent` requests at once.

    ThreadingHTTPServer starts one thread per connection without limit. Here the accept
    loop waits for a free slot instead, so excess clients queue in the listen backlog.
    Caddy sits in front and buffers request bodies, so a slow client holds a Caddy
    connection rather than one of these slots.
    """

    daemon_threads = True

    def __init__(self, address, handler, max_concurrent: int = 16):
        super().__init__(address, handler)
        self.slots = threading.BoundedSemaphore(max_concurrent)

    def process_request(self, request, client_address):
        self.slots.acquire()
        try:
            super().process_request(request, client_address)
        except BaseException:
            self.slots.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.slots.release()
