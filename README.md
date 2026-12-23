# Metricsis client libraries

Send events from your website, server or device to [Metricsis](https://metricsis.com) with a few
lines of code. The libraries send in batches, try again when the network fails, and store a
repeated event only once.

| You have | Install | Guide |
|---|---|---|
| A website | `npm install @metricsis/sdk` | [Browser](https://metricsis.com/docs/sdk-js/) |
| Node.js 20 or later | `npm install @metricsis/node` | [Node.js](https://metricsis.com/docs/sdk-node/) |
| Python 3.9 or later | `pip install metricsis` | [Python](https://metricsis.com/docs/sdk-python/) |
| A Raspberry Pi or Linux device | `pip install metricsis-raspberrypi` | [Raspberry Pi](https://metricsis.com/docs/raspberry-pi/) |
| An ESP32 | [metricsis-arduino](https://github.com/metricsis/metricsis-arduino) | [ESP32](https://metricsis.com/docs/esp32/) |

## Get started

1. Open the [console](https://app.metricsis.com), go to **Settings > API Keys** and create a key.
   The [free plan](https://metricsis.com/pricing/) is enough to start.
2. Install the library for your project and copy its example below.
3. Run it, then open the **Events** page in the console. Your event is there within seconds.

An event has a type (`order_placed`), a device id that says where it came from (`web-shop`) and
any JSON data you want to keep with it.

## Examples

### Website

```js
import { Metricsis } from "@metricsis/sdk";

const metricsis = new Metricsis({ apiKey: "mts_k_..." });

metricsis.track("page_view", "web-shop", { page: location.pathname });

document.querySelector("#buy").addEventListener("click", () => {
  metricsis.track("add_to_cart", "web-shop", { sku: "A-100", price: 19.9 });
});
```

A key in a web page is public. It can only write events, but use a separate key for each site and
list the site's address on it in the console (**Allowed websites**).

### Node.js

```js
import { Metricsis } from "@metricsis/node";

const metricsis = new Metricsis({ apiKey: process.env.METRICSIS_API_KEY });

metricsis.track("order_placed", "web-shop", {
  order_id: "ORD-123",
  total: 59.7,
  customer: { country: "DE" },
});

await metricsis.shutdown(); // when the program ends: sends what is still waiting
```

### Python

```python
import os
from metricsis import MetricsisClient

with MetricsisClient(api_key=os.environ["METRICSIS_API_KEY"]) as client:
    client.track("order_placed", device_id="erp-system", payload={"order_id": "ORD-123"})
```

### Raspberry Pi

```python
import os
import time
from metricsis_pi import DeviceClient

client = DeviceClient(api_key=os.environ["METRICSIS_API_KEY"], queue_dir="queue")
try:
    while True:
        with open("/sys/class/thermal/thermal_zone0/temp") as sensor:
            client.track("cpu_temperature", {"celsius": int(sensor.read()) / 1000})
        time.sleep(60)
finally:
    client.close()  # what could not be sent waits on disk for the next start
```

More: [a first script, MQTT and a service that starts at boot](raspberrypi/examples).

## Set it up with an AI assistant

Open your project in your coding assistant, copy this prompt and paste it:

```text
Add Metricsis event tracking to this project.

First read the guide for the library that fits this project:
- Web page (browser): npm install @metricsis/sdk, https://metricsis.com/docs/sdk-js/
- Node.js 20 or later: npm install @metricsis/node, https://metricsis.com/docs/sdk-node/
- Python 3.9 or later: pip install metricsis, https://metricsis.com/docs/sdk-python/
- Raspberry Pi or a Linux device: pip install metricsis-raspberrypi, https://metricsis.com/docs/raspberry-pi/
- ESP32 (Arduino): https://metricsis.com/docs/esp32/
- Any other language: the HTTP API, https://metricsis.com/docs/http-api/

Then:
1. Tell me which library you chose and why.
2. Install it with the package manager this project already uses.
3. Create one client for the whole application and close it when the application stops
   (shutdown() in JavaScript and Node.js, close() in Python).
4. Suggest 3 to 5 events that matter in this project. Wait for my answer, then add them.
5. Send one test event and tell me how to find it on the Events page of the console.

Rules:
- Never write the API key into code, a commit, a log or a URL. Read it from the
  METRICSIS_API_KEY environment variable and tell me where to set it. Only a web page carries
  its key in the page: use a separate key there and list the site's origin on it.
- Event types use only A-Z a-z 0-9 _ . - (for example order_placed), at most 100 characters.
- The payload is one JSON object. Do not use the keys _seq and _boot_id, and do not put
  passwords or card data in it.
- track() does not wait for the network and does not throw. Do not add your own retry or queue.
- Use only the functions in the guide. If something is missing there, ask me, do not guess.
```

## Good to know

- **Your key stays yours.** Keep it in an environment variable, not in code. The libraries never
  write it to a log or a URL.
- **`track()` never slows you down.** It puts the event in a buffer and returns at once.
- **No connection?** Events wait and are sent later. Each library's own page says what survives a
  restart: [js](js), [node](node), [python](python), [raspberrypi](raspberrypi).
- **Another language?** The [HTTP API](https://metricsis.com/docs/http-api/) is one POST request,
  and [other devices](https://metricsis.com/docs/device-recipes/) has short examples.

## Help

Open an [issue](https://github.com/metricsis/metricsis-sdk/issues) or write to
hello@metricsis.com. Never put an API key in an issue. To report a security problem, see
[SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE)
