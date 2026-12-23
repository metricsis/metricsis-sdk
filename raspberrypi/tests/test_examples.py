"""The examples and the systemd unit, without a stack: they parse on Python
3.9, hold no key, and the unit keeps the properties the README promises.
test_stack.py runs the examples against a real API and broker."""

import ast
import os
import re
import unittest

from support import HERE  # noqa: F401  (sets sys.path)

EXAMPLES = os.path.join(os.path.dirname(HERE), "examples")
UNIT = os.path.join(EXAMPLES, "systemd", "metricsis-agent.service")


class Examples(unittest.TestCase):
    def test_every_example_parses_on_python_3_9(self):
        names = [n for n in os.listdir(EXAMPLES) if n.endswith(".py")]
        self.assertEqual(sorted(names), ["agent.py", "http_basic.py", "mqtt_tls.py"])
        for name in names:
            with open(os.path.join(EXAMPLES, name), encoding="utf-8") as handle:
                ast.parse(handle.read(), filename=name, feature_version=(3, 9))

    def test_no_example_holds_a_key(self):
        for root, dirs, files in os.walk(EXAMPLES):
            dirs[:] = [d for d in dirs if d != "__pycache__"]
            for name in files:
                with open(os.path.join(root, name), encoding="utf-8") as handle:
                    self.assertIsNone(re.search(r"mts_k_[0-9a-f]{32}", handle.read()), name)


class Unit(unittest.TestCase):
    def setUp(self):
        with open(UNIT, encoding="utf-8") as handle:
            self.lines = [line.strip() for line in handle if line.strip() and not line.startswith("#")]

    def value(self, key):
        found = [line.split("=", 1)[1] for line in self.lines if line.startswith(key + "=")]
        self.assertEqual(len(found), 1, key)
        return found[0]

    def test_restarts_unattended_but_not_on_a_configuration_error(self):
        self.assertEqual(self.value("Restart"), "always")
        self.assertEqual(self.value("RestartPreventExitStatus"), "2")

    def test_drains_on_stop_and_keeps_its_queue(self):
        self.assertTrue(self.value("ExecStopPost").endswith("agent.py --drain"))
        self.assertEqual(self.value("StateDirectory"), "metricsis-agent")
        self.assertEqual(self.value("KillSignal"), "SIGTERM")
        # Longer than the agent's close (10 s) plus the drain (20 s).
        self.assertGreater(int(self.value("TimeoutStopSec")), 30)

    def test_runs_as_its_own_user_with_the_key_in_a_file(self):
        self.assertEqual(self.value("User"), "metricsis-agent")
        self.assertTrue(self.value("EnvironmentFile").startswith("/etc/metricsis-agent/"))
        self.assertEqual(self.value("NoNewPrivileges"), "yes")


if __name__ == "__main__":
    unittest.main()
