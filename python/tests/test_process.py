"""Process-level behaviour: the exit hook, fork safety, and what the package
needs to run (Python 3.9 syntax, the standard library only)."""

import ast
import os
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import unittest
import warnings

from stub import Stub, silent_server
from support import KEY

SRC = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))


def run_child(code, timeout=30):
    """Runs code in a fresh interpreter from an empty directory (-I: the current
    directory and PYTHONPATH are not searched)."""
    folder = tempfile.mkdtemp(prefix="metricsis-child-")
    script = os.path.join(folder, "child.py")
    with open(script, "w", encoding="utf-8") as handle:
        handle.write("import sys\nsys.path.insert(0, %r)\nfrom metricsis import MetricsisClient\n" % SRC)
        handle.write(textwrap.dedent(code))
    started = time.monotonic()
    done = subprocess.run([sys.executable, "-I", script], capture_output=True, text=True, timeout=timeout, cwd=folder)
    return done, time.monotonic() - started


class ExitHook(unittest.TestCase):
    def test_events_still_buffered_at_exit_are_sent(self):
        stub = Stub()
        self.addCleanup(stub.stop)
        done, _ = run_child("""
            client = MetricsisClient(%r, %r, allow_insecure_http=True, flush_interval=3600)
            for i in range(3):
                client.track("reading", "dev-1", {"i": i})
            # no flush, no close: the process just ends
        """ % (KEY, stub.url))
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual(done.stderr, "")
        total = 0
        for request in stub.requests:
            import json
            body = json.loads(request["body"])
            total += len(body["events"]) if "events" in body else 1
        self.assertEqual(total, 4, "the session event and three readings")

    def test_exit_waits_no_longer_than_the_close_timeout_when_the_platform_does_not_answer(self):
        listener, _held = silent_server()
        self.addCleanup(listener.close)
        port = listener.getsockname()[1]
        done, elapsed = run_child("""
            client = MetricsisClient(%r, "http://127.0.0.1:%d", allow_insecure_http=True,
                                     flush_interval=3600, close_timeout=1.0, request_timeout=30)
            client.track("reading", "dev-1")
        """ % (KEY, port))
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertLess(elapsed, 6.0, "the exit hook is bounded by close_timeout, not by request_timeout")

    def test_a_closed_client_does_not_flush_again_at_exit(self):
        stub = Stub()
        self.addCleanup(stub.stop)
        done, _ = run_child("""
            client = MetricsisClient(%r, %r, allow_insecure_http=True)
            client.track("reading", "dev-1")
            client.close()
        """ % (KEY, stub.url))
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual(len(stub.requests), 2)

    def test_the_key_is_not_in_the_output_of_a_failing_run(self):
        done, _ = run_child("""
            import logging
            logging.basicConfig(level=logging.DEBUG)
            client = MetricsisClient(%r, "http://127.0.0.1:9", allow_insecure_http=True, max_retries=1,
                                     close_timeout=2.0)
            client.track("reading", "dev-1")
            try:
                client.flush(timeout=3)
            except Exception as err:
                print(repr(err), err)
            client.close()
        """ % KEY)
        self.assertNotIn(KEY, done.stdout + done.stderr)
        self.assertNotIn(KEY[6:], done.stdout + done.stderr)


@unittest.skipUnless(hasattr(os, "fork"), "needs os.fork")
class Fork(unittest.TestCase):
    def test_a_forked_child_starts_clean_even_if_a_lock_was_held_at_the_fork(self):
        from support import ScriptedTransport
        from metricsis import MetricsisClient

        transport = ScriptedTransport()
        client = MetricsisClient(KEY, "https://api.example.test", transport=transport, flush_interval=3600)
        client.track("reading", "parent-before")
        held = threading.Event()
        release = threading.Event()

        def hold():
            with client._lock:
                held.set()
                release.wait(10)

        holder = threading.Thread(target=hold)
        holder.start()
        held.wait(5)
        read_end, write_end = os.pipe()
        with warnings.catch_warnings():
            # The test forks on purpose while another thread holds the lock.
            warnings.simplefilter("ignore", DeprecationWarning)
            pid = os.fork()
        if pid == 0:  # the child
            status = 1
            try:
                os.close(read_end)
                done = threading.Event()
                result = {}

                def work():
                    result["id"] = client.track("reading", "child")
                    result["buffered"] = client.stats()["buffered"]
                    done.set()

                threading.Thread(target=work, daemon=True).start()
                if done.wait(5):
                    os.write(write_end, ("%s %d" % ("ok" if result["id"] else "none", result["buffered"])).encode())
                    status = 0
                else:
                    os.write(write_end, b"deadlock")
            finally:
                os._exit(status)
        os.close(write_end)
        release.set()
        holder.join()
        answer = os.read(read_end, 100).decode()
        os.close(read_end)
        _, wait_status = os.waitpid(pid, 0)
        self.assertEqual(answer, "ok 2", "the child tracked without deadlock; its buffer holds only its own events (session + 1)")
        self.assertEqual(os.WEXITSTATUS(wait_status), 0)
        client.close()
        self.assertEqual(sum(1 for e in transport.events_sent() if e["device_id"] == "parent-before"), 1)

    def in_child(self, work):
        """Forks, runs work() in a thread of the child and returns what it wrote,
        or "deadlock" when it did not finish in 5 seconds."""
        read_end, write_end = os.pipe()
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)  # forking with threads, on purpose
            pid = os.fork()
        if pid == 0:
            try:
                out = ["deadlock"]

                def run():
                    try:
                        out[0] = work()
                    except BaseException as err:  # noqa: B036 - reported to the parent
                        out[0] = repr(err)

                runner = threading.Thread(target=run, daemon=True)
                runner.start()
                runner.join(5)
                os.write(write_end, str(out[0]).encode())
            finally:
                os._exit(0)
        os.close(write_end)
        with os.fdopen(read_end, "rb") as reader:
            answer = reader.read().decode()
        os.waitpid(pid, 0)
        return answer

    def test_a_child_has_its_own_id_factory_and_clock_lock(self):
        from support import ScriptedTransport
        from metricsis import MetricsisClient

        client = MetricsisClient(KEY, "https://api.example.test", transport=ScriptedTransport(),
                                 background=False, session_start_event=False)
        self.addCleanup(client.close)
        client.track("reading", "dev-1")
        # Far ahead, so both processes count up from the last id instead of drawing a new one.
        client._ulid._last_ms = int(time.time() * 1000) + 3_600_000
        with client._ulid._lock, client._clock._lock:  # held by a thread that the child does not have
            theirs = self.in_child(lambda: "%s %s" % (client.track("reading", "child"),
                                                      client.stats()["clock_source"]))
        ours = client.track("reading", "dev-1")
        self.assertRegex(theirs, r"^[0-9A-Z]{26} device$")
        self.assertNotEqual(theirs.split()[0], ours, "two events with one id: the platform would keep one")


class Packaging(unittest.TestCase):
    def sources(self):
        for name in sorted(os.listdir(os.path.join(SRC, "metricsis"))):
            if name.endswith(".py"):
                yield name, os.path.join(SRC, "metricsis", name)

    def test_every_module_parses_as_python_3_9(self):
        for name, path in self.sources():
            with open(path, encoding="utf-8") as handle:
                ast.parse(handle.read(), filename=name, feature_version=(3, 9))

    @unittest.skipUnless(hasattr(sys, "stdlib_module_names"), "Python 3.10 lists its own modules first")
    def test_only_the_standard_library_is_imported(self):
        allowed = set(sys.stdlib_module_names)
        for name, path in self.sources():
            with open(path, encoding="utf-8") as handle:
                tree = ast.parse(handle.read())
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    modules = [alias.name.split(".")[0] for alias in node.names]
                elif isinstance(node, ast.ImportFrom) and node.level == 0:
                    modules = [(node.module or "").split(".")[0]]
                else:
                    continue
                for module in modules:
                    self.assertIn(module, allowed, "%s imports %s, which is not in the standard library" % (name, module))

    def test_no_dynamic_code_no_process_spawning_no_debug_prints(self):
        banned_calls = {"eval", "exec", "compile", "__import__", "print", "input", "open"}
        banned_imports = {"pickle", "marshal", "subprocess", "shelve", "ctypes", "importlib"}
        for name, path in self.sources():
            with open(path, encoding="utf-8") as handle:
                tree = ast.parse(handle.read())
            for node in ast.walk(tree):
                if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
                    self.assertNotIn(node.func.id, banned_calls, "%s calls %s" % (name, node.func.id))
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        self.assertNotIn(alias.name.split(".")[0], banned_imports, name)
                if isinstance(node, ast.ImportFrom) and node.level == 0:
                    self.assertNotIn((node.module or "").split(".")[0], banned_imports, name)

    def test_the_type_marker_ships(self):
        self.assertTrue(os.path.exists(os.path.join(SRC, "metricsis", "py.typed")))

    def test_the_words_the_contract_forbids_are_absent(self):
        # No SDK mentions retention, data expiry or TTL; all plans store data forever.
        import re
        pattern = re.compile(r"\b(retention|ttl|data deletion|expir\w+ data)\b", re.IGNORECASE)
        for name, path in self.sources():
            with open(path, encoding="utf-8") as handle:
                self.assertIsNone(pattern.search(handle.read()), name)


if __name__ == "__main__":
    unittest.main()
