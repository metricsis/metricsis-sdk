"""The standard-library transport against a real local HTTP server."""

import os
import shutil
import socket
import ssl
import subprocess
import tempfile
import threading
import time
import unittest
import urllib.error

from stub import Stub, silent_server
from support import KEY, make_client  # noqa: F401

from metricsis import MetricsisClient, MetricsisRetryableError
from metricsis.transport import TransportError, UrllibTransport


class Transport(unittest.TestCase):
    def setUp(self):
        self.stub = Stub()
        self.addCleanup(self.stub.stop)
        self.transport = UrllibTransport("metricsis-python/test")

    def test_post_sends_the_headers_and_parses_the_answer(self):
        reply = self.transport.post(self.stub.url + "/v1/events/batch", {"X-API-Key": KEY, "Content-Type": "application/json"},
                                    b'{"events":[]}', 5)
        self.assertEqual(reply.status, 202)
        self.assertEqual(reply.headers["content-type"], "application/json")
        sent = self.stub.requests[0]
        self.assertEqual(sent["path"], "/v1/events/batch")
        self.assertEqual({k.lower(): v for k, v in sent["headers"].items()}["x-api-key"], KEY)
        self.assertTrue(sent["headers"]["User-Agent"].startswith("metricsis-python/"))

    def test_get_sends_only_the_given_headers_and_parses_the_answer(self):
        self.stub.get_script = [(200, {}, {"data": {"unix_ms": 1792336800000}})]
        reply = self.transport.get(self.stub.url + "/v1/time", {"Accept": "application/json"}, 5)
        self.assertEqual(reply.status, 200)
        self.assertEqual(reply.body, b'{"data": {"unix_ms": 1792336800000}}')
        sent = {k.lower(): v for k, v in self.stub.get_requests[0]["headers"].items()}
        self.assertEqual(self.stub.get_requests[0]["path"], "/v1/time")
        self.assertEqual(sent["accept"], "application/json")
        self.assertNotIn("x-api-key", sent)
        self.assertNotIn("content-type", sent)
        self.assertTrue(sent["user-agent"].startswith("metricsis-python/"))
        self.assertEqual(self.stub.requests, [], "a GET is not a POST")

    def test_get_does_not_follow_a_redirect(self):
        elsewhere = Stub()
        self.addCleanup(elsewhere.stop)
        self.stub.get_script = [(302, {"Location": elsewhere.url + "/v1/time"}, b"")]
        reply = self.transport.get(self.stub.url + "/v1/time", {"Accept": "application/json"}, 5)
        self.assertEqual(reply.status, 302)
        self.assertEqual(elsewhere.get_requests, [])

    def test_get_refuses_an_oversized_answer_and_times_out_without_secrets(self):
        self.stub.get_script = [(200, {}, b"x" * (1024 * 1024 + 10))]
        with self.assertRaises(TransportError) as ctx:
            self.transport.get(self.stub.url + "/v1/time", {}, 5)
        self.assertEqual(ctx.exception.kind, "too_large")
        listener, _held = silent_server()
        self.addCleanup(listener.close)
        with self.assertRaises(TransportError) as ctx:
            self.transport.get("http://127.0.0.1:%d/v1/time" % listener.getsockname()[1], {}, 0.5)
        self.assertEqual(ctx.exception.kind, "timeout")
        self.assertNotIn("127.0.0.1", str(ctx.exception))

    def test_a_full_client_checks_the_clock_over_the_wire_without_its_key(self):
        now_ms = int(time.time() * 1000)
        self.stub.get_script = [(200, {}, {"data": {"unix_ms": now_ms + 10_800_000}, "meta": {"request_id": "r"}})]
        client = MetricsisClient(KEY, self.stub.url, allow_insecure_http=True, background=False, session_start_event=False)
        client.track("reading", "dev-1")
        client.flush()
        self.assertEqual([r["path"] for r in self.stub.get_requests], ["/v1/time"])
        self.assertNotIn("x-api-key", {k.lower() for k in self.stub.get_requests[0]["headers"]})
        self.assertEqual([r["path"] for r in self.stub.requests], ["/v1/events/batch"])
        self.assertNotIn("X-Client-Time", self.stub.requests[0]["headers"])
        self.assertAlmostEqual(client.stats()["clock_offset_ms"], 10_800_000, delta=2000)

    def test_error_statuses_are_answers_not_exceptions(self):
        self.stub.script = [(429, {"Retry-After": "7"}, {"error": {"code": "ING_RATE_LIMITED", "message": "x"}}),
                            (503, {}, b"<html>")]
        first = self.transport.post(self.stub.url + "/v1/events", {}, b"{}", 5)
        second = self.transport.post(self.stub.url + "/v1/events", {}, b"{}", 5)
        self.assertEqual((first.status, first.headers["retry-after"], second.status, second.body), (429, "7", 503, b"<html>"))

    def test_a_redirect_is_not_followed_and_the_key_goes_nowhere_else(self):
        elsewhere = Stub()
        self.addCleanup(elsewhere.stop)
        self.stub.script = [(302, {"Location": elsewhere.url + "/steal"}, b"")]
        reply = self.transport.post(self.stub.url + "/v1/events", {"X-API-Key": KEY}, b"{}", 5)
        self.assertEqual(reply.status, 302)
        self.assertEqual(elsewhere.requests, [])

    def test_a_client_that_meets_a_redirect_keeps_its_events_and_does_not_follow(self):
        elsewhere = Stub()
        self.addCleanup(elsewhere.stop)
        self.stub.default = (307, {"Location": elsewhere.url + "/v1/events"}, b"")
        client = MetricsisClient(KEY, self.stub.url, allow_insecure_http=True, background=False, session_start_event=False,
                                 max_retries=0)
        client.track("reading", "dev-1")
        with self.assertRaises(MetricsisRetryableError) as ctx:
            client.flush()
        self.assertEqual(ctx.exception.code, "HTTP_307")
        self.assertEqual((client.state, client.stats()["buffered"]), ("running", 1))
        self.assertEqual(elsewhere.requests, [])

    def test_an_oversized_answer_is_refused(self):
        self.stub.script = [(200, {}, b"x" * (1024 * 1024 + 10))]
        with self.assertRaises(TransportError) as ctx:
            self.transport.post(self.stub.url + "/v1/events", {}, b"{}", 5)
        self.assertEqual(ctx.exception.kind, "too_large")

    def test_a_silent_server_times_out(self):
        listener, _held = silent_server()
        self.addCleanup(listener.close)
        started = time.monotonic()
        with self.assertRaises(TransportError) as ctx:
            self.transport.post("http://127.0.0.1:%d/v1/events" % listener.getsockname()[1], {"X-API-Key": KEY}, b"{}", 0.5)
        self.assertEqual(ctx.exception.kind, "timeout")
        self.assertLess(time.monotonic() - started, 3)
        self.assertNotIn(KEY, ctx.exception.message)

    def test_a_server_that_answers_a_byte_at_a_time_is_cut_at_the_timeout(self):
        # A socket timeout bounds one read, so each byte used to start it anew.
        def drip(*parts):
            def answer(handler):
                try:
                    for part in parts:
                        handler.wfile.write(part)
                        handler.wfile.flush()
                    for _ in range(40):
                        handler.wfile.write(b"x")
                        handler.wfile.flush()
                        time.sleep(0.1)
                except OSError:
                    pass
            return answer

        head = b"HTTP/1.1 202 Accepted\r\n"
        for name, answer in (("body", drip(head, b"Content-Length: 40\r\n\r\n")), ("headers", drip(head, b"X-Slow: "))):
            for method in ("post", "get"):
                with self.subTest(name + " of a " + method):
                    self.stub.script = self.stub.get_script = [(202, {}, answer)]
                    started = time.monotonic()
                    with self.assertRaises(TransportError) as ctx:
                        if method == "post":
                            self.transport.post(self.stub.url + "/v1/events", {}, b"{}", 0.5)
                        else:
                            self.transport.get(self.stub.url + "/v1/time", {}, 0.5)
                    self.assertEqual(ctx.exception.kind, "timeout")
                    self.assertLess(time.monotonic() - started, 2)

    def test_a_large_body_arrives_whole(self):
        body = os.urandom(1024 * 1024 + 7)
        self.stub.script = [(200, {}, {"data": {}})]
        self.assertEqual(self.transport.post(self.stub.url + "/v1/events", {}, body, 10).status, 200)
        self.assertEqual(self.stub.requests[0]["body"], body)

    def test_a_refused_connection_is_a_transport_error_without_secrets(self):
        import socket
        probe = socket.socket()
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
        probe.close()
        with self.assertRaises(TransportError) as ctx:
            self.transport.post("http://127.0.0.1:%d/v1/events" % port, {"X-API-Key": KEY}, b"{}", 2)
        self.assertEqual(ctx.exception.kind, "connection")
        self.assertNotIn(KEY, str(ctx.exception))
        self.assertNotIn("127.0.0.1", str(ctx.exception))

    def test_garbage_instead_of_http_is_a_transport_error(self):
        def garbage(handler):
            handler.wfile.write(b"this is not http\r\n\r\n")
            handler.wfile.flush()
            handler.connection.close()

        self.stub.script = [(0, {}, garbage)]
        with self.assertRaises(TransportError):
            self.transport.post(self.stub.url + "/v1/events", {}, b"{}", 2)

    def test_a_connection_dropped_mid_answer_is_a_transport_error(self):
        def drop(handler):
            handler.wfile.write(b"HTTP/1.1 202 Accepted\r\nContent-Length: 500\r\n\r\npartial")
            handler.wfile.flush()
            handler.connection.close()

        self.stub.script = [(0, {}, drop)]
        with self.assertRaises(TransportError):
            self.transport.post(self.stub.url + "/v1/events", {}, b"{}", 2)

    def test_a_full_client_through_the_wire(self):
        client = MetricsisClient(KEY, self.stub.url, allow_insecure_http=True, background=False)
        for i in range(3):
            client.track("reading", "dev-1", {"i": i})
        result = client.flush()
        self.assertEqual(result.delivered, 4)
        self.assertEqual([r["path"] for r in self.stub.requests], ["/v1/events", "/v1/events/batch"])
        self.assertEqual(self.stub.requests[0]["headers"]["Content-Type"], "application/json")
        self.assertIn("X-Client-Time", self.stub.requests[0]["headers"])

    def test_a_429_through_the_wire_pauses_with_the_servers_retry_after(self):
        self.stub.script = [(429, {"Retry-After": "12"}, {"error": {"code": "ING_RATE_LIMITED", "message": "slow"},
                                                           "meta": {"request_id": "r-429"}})]
        client = MetricsisClient(KEY, self.stub.url, allow_insecure_http=True, background=False, session_start_event=False)
        client.track("reading", "dev-1")
        with self.assertRaises(MetricsisRetryableError) as ctx:
            client.flush()
        self.assertEqual(ctx.exception.retry_after, 12)
        self.assertEqual(ctx.exception.request_id, "r-429")
        self.assertEqual(client.stats()["buffered"], 1)


class TlsReasons(unittest.TestCase):
    """Each TLS failure class is named, in OpenSSL's fixed words only."""

    @staticmethod
    def wrapped(err):
        """What urllib raises for a failed handshake."""
        return urllib.error.URLError(err)

    def describe(self, err):
        transport = UrllibTransport("metricsis-python/test")

        class Opener:
            def open(self, request, timeout):
                raise err

        transport._opener = Opener()
        with self.assertRaises(TransportError) as ctx:
            transport.post("https://api.example.test/v1/events/batch", {"X-API-Key": KEY}, b"{}", 1)
        self.assertEqual(ctx.exception.kind, "tls")
        self.assertNotIn(KEY, ctx.exception.message)
        return ctx.exception

    def test_an_untrusted_issuer_names_the_check_and_points_at_ca_bundle(self):
        err = ssl.SSLCertVerificationError(1, "certificate verify failed: unable to get local issuer certificate")
        err.verify_code, err.verify_message = 20, "unable to get local issuer certificate"
        got = self.describe(self.wrapped(err))
        self.assertEqual(got.reason, "certificate")
        self.assertIn("unable to get local issuer certificate", got.message)
        self.assertIn("ca_bundle", got.message)

    def test_an_expired_certificate_names_the_check_without_the_ca_hint(self):
        err = ssl.SSLCertVerificationError(1, "certificate verify failed: certificate has expired")
        err.verify_code, err.verify_message = 10, "certificate has expired"
        got = self.describe(self.wrapped(err))
        self.assertEqual(got.reason, "certificate")
        self.assertIn("certificate has expired", got.message)
        self.assertNotIn("ca_bundle", got.message)

    def test_a_host_name_mismatch_is_named_without_the_host(self):
        err = ssl.SSLCertVerificationError(1, "certificate verify failed: Hostname mismatch")
        err.verify_code = 62
        err.verify_message = "Hostname mismatch, certificate is not valid for 'secret-host.internal'."
        got = self.describe(self.wrapped(err))
        self.assertEqual(got.reason, "hostname")
        self.assertNotIn("secret-host", got.message)

    def test_a_port_that_does_not_speak_tls_is_a_protocol_failure(self):
        err = ssl.SSLError(1, "[SSL: WRONG_VERSION_NUMBER] wrong version number (_ssl.c:1000)")
        err.reason = "WRONG_VERSION_NUMBER"
        got = self.describe(self.wrapped(err))
        self.assertEqual(got.reason, "protocol")
        self.assertIn("WRONG_VERSION_NUMBER", got.message)
        self.assertIn("HTTPS", got.message)

    def test_no_shared_version_and_an_unknown_reason_are_protocol_failures(self):
        old = ssl.SSLError(1, "x")
        old.reason = "TLSV1_ALERT_PROTOCOL_VERSION"
        self.assertIn("TLS 1.2", self.describe(self.wrapped(old)).message)
        odd = ssl.SSLError(1, "x")
        odd.reason = "not a mnemonic: 10.0.0.7"
        got = self.describe(self.wrapped(odd))
        self.assertEqual((got.reason, got.message), ("protocol", "The TLS handshake failed."))

    def test_a_hang_up_mid_handshake_is_named_also_when_not_wrapped(self):
        got = self.describe(ssl.SSLEOFError(8, "EOF occurred in violation of protocol"))
        self.assertEqual(got.reason, "closed")

    def test_other_failures_carry_no_tls_reason(self):
        listener, _held = silent_server()
        self.addCleanup(listener.close)
        with self.assertRaises(TransportError) as ctx:
            UrllibTransport("t").post("http://127.0.0.1:%d/v1/events" % listener.getsockname()[1], {}, b"{}", 0.3)
        self.assertEqual((ctx.exception.kind, ctx.exception.reason), ("timeout", ""))


@unittest.skipUnless(shutil.which("openssl"), "openssl is not installed")
class Tls(unittest.TestCase):
    def certificate(self, san="DNS:localhost,IP:127.0.0.1"):
        """A self-signed certificate (its own authority) and a TLS stub serving it."""
        folder = tempfile.mkdtemp(prefix="metricsis-tls-")
        self.addCleanup(shutil.rmtree, folder, True)
        cert, key = os.path.join(folder, "c.pem"), os.path.join(folder, "k.pem")
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", key, "-out", cert,
                        "-days", "1", "-subj", "/CN=localhost", "-addext", "subjectAltName=" + san],
                       check=True, capture_output=True)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(cert, key)
        stub = Stub(tls_context=context)
        self.addCleanup(stub.stop)
        return cert, stub

    def test_the_ca_bundle_makes_a_private_authority_trusted(self):
        cert, stub = self.certificate()
        client = MetricsisClient(KEY, "https://127.0.0.1:%d" % stub.port, background=False, session_start_event=False,
                                 max_retries=0, ca_bundle=cert)
        client.track("reading", "dev-1")
        self.assertEqual(client.flush().delivered, 1)
        self.assertEqual(len(stub.requests), 1)

    def test_without_the_ca_bundle_the_reason_is_the_certificate(self):
        _cert, stub = self.certificate()
        client = MetricsisClient(KEY, "https://127.0.0.1:%d" % stub.port, background=False, session_start_event=False,
                                 max_retries=0)
        client.track("reading", "dev-1")
        with self.assertLogs("metricsis", level="WARNING") as logs, self.assertRaises(MetricsisRetryableError):
            client.flush()
        self.assertIn("certificate was refused", client.last_error.message)
        self.assertIn("ca_bundle", client.last_error.message)
        self.assertIn("certificate was refused", "\n".join(r.getMessage() for r in logs.records))
        self.assertEqual(stub.requests, [])

    def test_a_trusted_certificate_for_another_name_is_a_hostname_failure(self):
        cert, stub = self.certificate(san="DNS:other.example")
        transport = UrllibTransport("metricsis-python/test", cert)
        with self.assertRaises(TransportError) as ctx:
            transport.post("https://127.0.0.1:%d/v1/events" % stub.port, {"X-API-Key": KEY}, b"{}", 5)
        self.assertEqual((ctx.exception.kind, ctx.exception.reason), ("tls", "hostname"))
        self.assertNotIn("127.0.0.1", ctx.exception.message)
        self.assertNotIn("other.example", ctx.exception.message)
        self.assertEqual(stub.requests, [])

    def test_https_to_a_plain_http_port_is_a_protocol_failure(self):
        listener = socket.socket()
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        self.addCleanup(listener.close)

        def answer_in_plain_http():
            try:
                conn, _ = listener.accept()
            except OSError:
                return
            with conn:
                # Read the ClientHello first: closing with it unread would send a
                # reset, and the client would see a connection error instead.
                conn.settimeout(5)
                conn.recv(16384)
                conn.sendall(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")

        threading.Thread(target=answer_in_plain_http, daemon=True).start()
        with self.assertRaises(TransportError) as ctx:
            UrllibTransport("metricsis-python/test").post(
                "https://127.0.0.1:%d/v1/events" % listener.getsockname()[1], {"X-API-Key": KEY}, b"{}", 5)
        self.assertEqual(ctx.exception.kind, "tls")
        self.assertIn(ctx.exception.reason, ("protocol", "closed"))

    def test_a_certificate_the_system_does_not_trust_is_refused_before_the_key_is_sent(self):
        _cert, stub = self.certificate()
        client = MetricsisClient(KEY, "https://127.0.0.1:%d" % stub.port, background=False, session_start_event=False,
                                 max_retries=0)
        client.track("reading", "dev-1")
        with self.assertRaises(MetricsisRetryableError) as ctx:
            client.flush()
        self.assertEqual(ctx.exception.code, "SDK_NETWORK_ERROR")
        self.assertEqual(stub.requests, [], "no request, so no key, reached a server with an untrusted certificate")
        self.assertEqual(client.stats()["buffered"], 1)


if __name__ == "__main__":
    unittest.main()
