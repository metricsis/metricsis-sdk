// Tracks, awaits shutdown(), prints the stats as the last line.
import { Metricsis } from "../../dist/esm/index.js";

const client = new Metricsis({
  apiKey: process.env.METRICSIS_TEST_KEY,
  endpoint: process.env.METRICSIS_TEST_URL,
  allowInsecureHttp: true,
  persistence: process.env.METRICSIS_TEST_SPILL ? { path: process.env.METRICSIS_TEST_SPILL } : false,
  maxRetries: 0,
  shutdownTimeout: 3000,
  sessionStartEvent: false,
  logger: null,
});
client.track("job_finished", "nightly-job", { ok: true });
await client.shutdown();
console.log(JSON.stringify(client.stats()));
