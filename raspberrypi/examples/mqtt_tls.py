"""The same reading over MQTT with TLS (trial, premium_monthly, premium_yearly
and enterprise plans; the free plan does not include MQTT).

    pip install "metricsis-raspberrypi[mqtt]"
    export METRICSIS_API_KEY=mts_k_...
    export METRICSIS_TENANT_ID=42                  # Settings > Organization
    export METRICSIS_PROJECT_ID=0b9c8f4e-...       # the project's page
    export METRICSIS_BROKER=mqtt.metricsis.com
    python3 mqtt_tls.py

Over MQTT the broker confirms each message, but the platform can still drop
it without telling the device: a plan without MQTT, or a month's quota used
up. "handed to broker" is all the device can know. Use http_basic.py when
you need the platform's answer.
"""

import os
import platform
import sys
import time

from metricsis_pi import DeviceClient, MetricsisConfigError, MQTTTransport

from http_basic import cpu_temperature


def main():
    try:
        transport = MQTTTransport(
            os.environ.get("METRICSIS_BROKER", "mqtt.metricsis.com"),
            os.environ.get("METRICSIS_TENANT_ID", ""),
            os.environ.get("METRICSIS_PROJECT_ID", ""),
            os.environ.get("METRICSIS_DEVICE_ID", platform.node()),
            port=int(os.environ.get("METRICSIS_BROKER_PORT", "8883")),
            ca_certs=os.environ.get("METRICSIS_CA_FILE") or None,
        )
        client = DeviceClient(os.environ.get("METRICSIS_API_KEY", ""),
                              os.environ.get("METRICSIS_ENDPOINT", "https://api.metricsis.com"),
                              transport=transport, queue_dir="queue",
                              allow_insecure_http=os.environ.get("METRICSIS_ALLOW_HTTP") == "1")
    except MetricsisConfigError as err:
        print("Configuration problem: %s" % err, file=sys.stderr)
        return 2
    count = int(os.environ.get("METRICSIS_EXAMPLE_COUNT", "0"))
    sent = 0
    try:
        while count == 0 or sent < count:
            client.track("cpu_temperature", {"celsius": cpu_temperature()})
            sent += 1
            if count == 0 or sent < count:
                time.sleep(float(os.environ.get("METRICSIS_EXAMPLE_INTERVAL", "10")))
    except KeyboardInterrupt:
        pass
    state = client.state  # close() turns it into "closed"
    client.close()
    stats = client.stats()
    print("handed to broker %s, queued %s, state %s" % (stats["handed_to_broker"], stats["queued"], state),
          flush=True)
    return 0 if state != "halted" else 1


if __name__ == "__main__":
    sys.exit(main())
