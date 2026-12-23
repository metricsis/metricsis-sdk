"""The first sketch: the Pi's CPU temperature every 10 seconds, over HTTPS.

Works on every plan, the free plan included (60 requests a minute and 1,000
events a month: one reading every 10 seconds uses the month in under three
hours, so lower the rate or stop it after trying). Run it:

    export METRICSIS_API_KEY=mts_k_...      # Settings > API Keys in the console
    python3 http_basic.py

Stop it with Ctrl+C: what is still buffered is sent, or written to ./queue and
sent on the next start.
"""

import os
import signal
import sys
import time

from metricsis_pi import DeviceClient, MetricsisConfigError

THERMAL = "/sys/class/thermal/thermal_zone0/temp"


def cpu_temperature():
    """Degrees Celsius, or None on a machine without the sensor."""
    try:
        with open(THERMAL, encoding="ascii") as handle:
            return int(handle.read().strip()) / 1000.0
    except (OSError, ValueError):
        return None


def main():
    key = os.environ.get("METRICSIS_API_KEY", "")
    endpoint = os.environ.get("METRICSIS_ENDPOINT", "https://api.metricsis.com")
    try:
        client = DeviceClient(key, endpoint, queue_dir="queue",
                              allow_insecure_http=os.environ.get("METRICSIS_ALLOW_HTTP") == "1")
    except MetricsisConfigError as err:
        print("Configuration problem: %s" % err, file=sys.stderr)
        return 2
    stop = []
    signal.signal(signal.SIGTERM, lambda *_: stop.append(True))
    count = int(os.environ.get("METRICSIS_EXAMPLE_COUNT", "0"))  # 0: until stopped
    sent = 0
    try:
        while not stop and (count == 0 or sent < count):
            client.track("cpu_temperature", {"celsius": cpu_temperature()})
            sent += 1
            print("tracked reading %d, state %s" % (sent, client.state), flush=True)
            if count == 0 or sent < count:
                time.sleep(float(os.environ.get("METRICSIS_EXAMPLE_INTERVAL", "10")))
    except KeyboardInterrupt:
        pass
    state = client.state  # close() turns it into "closed"
    client.close()
    stats = client.stats()
    print("delivered %s, queued for the next start %s, state %s"
          % (stats["delivered"], stats["queued"], state), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
