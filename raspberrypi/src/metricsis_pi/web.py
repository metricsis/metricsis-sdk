"""The HTTP client: the base SDK's urllib transport plus a GET for the clock."""

from __future__ import annotations

import http.client
import socket
import urllib.error
import urllib.request
from typing import Mapping

from metricsis.transport import Response, TransportError, UrllibTransport


class PiHTTP(UrllibTransport):
    """Verifies certificates, follows no redirects (the base class), and adds
    ``get`` for ``GET /v1/time``, which carries no key."""

    def get(self, url: str, headers: Mapping[str, str], timeout: float) -> Response:
        request = urllib.request.Request(url, method="GET")
        for name, value in headers.items():
            request.add_header(name, value)
        request.add_header("User-Agent", self._user_agent)
        try:
            with self._opener.open(request, timeout=timeout) as reply:
                return self._read(reply.status, reply.headers, reply)
        except urllib.error.HTTPError as err:
            try:
                return self._read(err.code, err.headers, err)
            finally:
                err.close()
        except (urllib.error.URLError, socket.timeout, TimeoutError, http.client.HTTPException, OSError, ValueError):
            raise TransportError("connection", "The clock check could not reach the server.") from None
