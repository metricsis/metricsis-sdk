"""A small HTTP server for the transport and process tests: records requests and
answers from a script, in the test process."""

import json
import socket
import ssl
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Stub:
    def __init__(self, tls_context=None):
        self.requests = []
        self.script = []
        self.default = (202, {}, None)
        # GET /v1/time (the clock check) is kept apart from the POSTs so that the
        # tests which count requests to the event endpoints do not see it.
        self.get_requests = []
        self.get_script = []
        self.lock = threading.Lock()
        stub = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def do_GET(self):
                with stub.lock:
                    stub.get_requests.append({"path": self.path, "headers": dict(self.headers.items())})
                    step = stub.get_script.pop(0) if stub.get_script else None
                status, headers, payload = step or (404, {}, {"error": {"code": "NOT_FOUND", "message": "x"}})
                if callable(payload):
                    payload(self)
                    return
                raw = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
                self.send_response(status)
                for name, value in headers.items():
                    self.send_header(name, value)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length)
                with stub.lock:
                    stub.requests.append({"path": self.path, "headers": dict(self.headers.items()), "body": body})
                    step = stub.script.pop(0) if stub.script else None
                if step is None:
                    status, headers, payload = stub.default
                    if payload is None:
                        parsed = json.loads(body)
                        if "events" in parsed:
                            payload = {"data": {"accepted": len(parsed["events"]), "duplicates": 0, "rejected": 0, "errors": None},
                                       "meta": {"request_id": "stub"}}
                        else:
                            payload = {"data": {"event_id": parsed.get("event_id", ""), "accepted": True, "duplicate": False,
                                                "time_offset_ms": 0}, "meta": {"request_id": "stub"}}
                else:
                    status, headers, payload = step
                if callable(payload):
                    payload(self)
                    return
                raw = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
                self.send_response(status)
                for name, value in headers.items():
                    self.send_header(name, value)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        if tls_context is not None:
            self.server.socket = tls_context.wrap_socket(self.server.socket, server_side=True)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    @property
    def port(self):
        return self.server.server_address[1]

    @property
    def url(self):
        return "http://127.0.0.1:%d" % self.port

    def stop(self):
        self.server.shutdown()
        self.server.server_close()


def silent_server():
    """Accepts connections and never answers."""
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(8)
    held = []

    def accept():
        while True:
            try:
                conn, _ = listener.accept()
            except OSError:
                return
            held.append(conn)

    threading.Thread(target=accept, daemon=True).start()
    return listener, held
