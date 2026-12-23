# Metricsis client libraries

Send events from your apps, services and devices to a [Metricsis](https://metricsis.com) project.
Every library batches events, retries what failed, keeps what it could not send, and gives each
event an id so a retry is stored once.

| For | Package | Install | Guide |
|---|---|---|---|
| Web pages | [`js`](js) | `npm install @metricsis/sdk` | [Browser](https://metricsis.com/docs/sdk-js/) |
| Node.js 20 or later | [`node`](node) | `npm install @metricsis/node` | [Node.js](https://metricsis.com/docs/sdk-node/) |
| Python 3.9 or later | [`python`](python) | `pip install metricsis` | [Python](https://metricsis.com/docs/sdk-python/) |
| Raspberry Pi and other Linux devices | [`raspberrypi`](raspberrypi) | `pip install metricsis-raspberrypi` | [Raspberry Pi](https://metricsis.com/docs/raspberry-pi/) |
| ESP32 (Arduino) | [metricsis-arduino](https://github.com/metricsis/metricsis-arduino) | see its README | [ESP32](https://metricsis.com/docs/esp32/) |

You need a project and its API key: in the [console](https://app.metricsis.com), open
**Settings > API Keys**. The free plan is enough to start.

```js
import { Metricsis } from "@metricsis/node";

const metricsis = new Metricsis({ apiKey: process.env.METRICSIS_API_KEY });
metricsis.track("order_placed", "erp-system", { order_id: "ORD-123" });
await metricsis.shutdown();
```

```python
from metricsis import MetricsisClient

with MetricsisClient(api_key="mts_k_...") as client:
    client.track("order_placed", device_id="erp-system", payload={"order_id": "ORD-123"})
```

No library of ours for your language? The [HTTP API](https://metricsis.com/docs/http-api/) is one
POST request, and [device recipes](https://metricsis.com/docs/device-recipes/) has short examples.

`contract/` holds the behaviour the libraries share (limits, answers, retries) as test vectors.
Every library's tests read it.

## Help

Open an issue here, or write to hello@metricsis.com. Never put an API key in an issue. For a
security problem, see [SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE)
