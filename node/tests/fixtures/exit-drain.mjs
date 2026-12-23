// Tracks three events and just ends: nothing calls flush() or shutdown(). The exit
// drain (beforeExit) has to deliver them.
import { Metricsis } from "../../dist/esm/index.js";

const client = new Metricsis({
  apiKey: process.env.METRICSIS_TEST_KEY,
  endpoint: process.env.METRICSIS_TEST_URL,
  allowInsecureHttp: true,
  persistence: process.env.METRICSIS_TEST_SPILL ? { path: process.env.METRICSIS_TEST_SPILL } : false,
  maxRetries: Number(process.env.METRICSIS_TEST_RETRIES ?? 3),
  shutdownTimeout: Number(process.env.METRICSIS_TEST_SHUTDOWN ?? 5000),
  sessionStartEvent: false,
  logger: null,
});
for (let i = 0; i < 3; i++) {
  client.track("cron_run", "nightly-job", { i });
}
