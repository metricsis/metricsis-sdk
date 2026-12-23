"""A long-running agent for systemd (systemd/metricsis-agent.service).

Reads its settings from the environment (the unit's EnvironmentFile), sends
the CPU temperature every METRICSIS_INTERVAL seconds, logs to stdout (journald
keeps it) and, on SIGTERM, makes one bounded attempt to send what is buffered
and writes the rest to the disk queue, which the next start sends first.

    python3 agent.py            run until stopped
    python3 agent.py --drain    send what the disk queue holds, then exit
                                (the unit's ExecStopPost)

Settings:
    METRICSIS_API_KEY            required
    METRICSIS_ENDPOINT           default https://api.metricsis.com
    METRICSIS_QUEUE_DIR          default $STATE_DIRECTORY/queue (systemd), else ./queue
    METRICSIS_DEVICE_ID          default the host name
    METRICSIS_INTERVAL           seconds between readings, default 10
    METRICSIS_TRANSPORT          http (default) or mqtt
    METRICSIS_BROKER, METRICSIS_BROKER_PORT, METRICSIS_TENANT_ID,
    METRICSIS_PROJECT_ID, METRICSIS_CA_FILE   for mqtt
"""

import logging
import os
import platform
import signal
import sys
import threading

from metricsis_pi import DeviceClient, MetricsisConfigError, MetricsisError, MQTTTransport

THERMAL = "/sys/class/thermal/thermal_zone0/temp"
STATS_EVERY = 300.0


def reading():
    try:
        with open(THERMAL, encoding="ascii") as handle:
            return {"celsius": int(handle.read().strip()) / 1000.0}
    except (OSError, ValueError):
        return {"celsius": None}


def build_client(env, log):
    queue = env.get("METRICSIS_QUEUE_DIR") or os.path.join(env.get("STATE_DIRECTORY", "."), "queue")
    device = env.get("METRICSIS_DEVICE_ID") or platform.node()
    transport = None
    if env.get("METRICSIS_TRANSPORT", "http") == "mqtt":
        transport = MQTTTransport(env.get("METRICSIS_BROKER", "mqtt.metricsis.com"),
                                  env.get("METRICSIS_TENANT_ID", ""), env.get("METRICSIS_PROJECT_ID", ""),
                                  device, port=int(env.get("METRICSIS_BROKER_PORT", "8883")),
                                  tls=env.get("METRICSIS_BROKER_TLS", "1") != "0",
                                  allow_insecure_mqtt=env.get("METRICSIS_BROKER_TLS") == "0",
                                  ca_certs=env.get("METRICSIS_CA_FILE") or None)
    return DeviceClient(env.get("METRICSIS_API_KEY", ""), env.get("METRICSIS_ENDPOINT", "https://api.metricsis.com"),
                        transport=transport, device_id=device, queue_dir=queue, logger=log,
                        previous_api_key=env.get("METRICSIS_PREVIOUS_API_KEY") or None,
                        adopt_legacy_queue=env.get("METRICSIS_ADOPT_LEGACY_QUEUE") == "1",
                        close_timeout=float(env.get("METRICSIS_CLOSE_TIMEOUT", "10")),
                        allow_insecure_http=env.get("METRICSIS_ALLOW_HTTP") == "1")


def main(argv):
    logging.basicConfig(level=logging.INFO, stream=sys.stdout, format="%(levelname)s %(message)s")
    log = logging.getLogger("metricsis")
    env = dict(os.environ)
    drain = "--drain" in argv
    try:
        client = build_client(env, log)
    except MetricsisConfigError as err:
        log.error("configuration: %s", err)
        return 2  # systemd's RestartPreventExitStatus=2: a wrong setting does not loop
    if drain:
        queued = client.stats()["queued"]
        try:
            client.flush(timeout=float(env.get("METRICSIS_DRAIN_TIMEOUT", "20")))
        except MetricsisError as err:
            log.warning("drain: %s; the rest stays queued for the next start", err.code)
        client.close(timeout=0)
        log.info("drain: %d queued at start, %d left", queued, client.stats()["queued"])
        return 0

    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    interval = float(env.get("METRICSIS_INTERVAL", "10"))
    log.info("agent started: device %s over %s", env.get("METRICSIS_DEVICE_ID") or platform.node(),
             client.stats()["transport"])
    since_stats = 0.0
    while not stop.is_set():
        client.track("cpu_temperature", reading())
        stop.wait(interval)
        since_stats += interval
        if since_stats >= STATS_EVERY:
            since_stats = 0.0
            stats = client.stats()
            log.info("stats: state=%s delivered=%s queued=%s dropped=%s", stats["state"], stats["delivered"],
                     stats["queued"], stats["dropped_overflow"])
    state = client.state
    client.close()
    stats = client.stats()
    log.info("agent stopped: state=%s delivered=%s, queued for the next start=%s", state, stats["delivered"],
             stats["queued"])
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
