// The same, from a CommonJS program.
const { Metricsis } = require("../../dist/cjs/index.js");

const client = new Metricsis({
  apiKey: process.env.METRICSIS_TEST_KEY,
  endpoint: process.env.METRICSIS_TEST_URL,
  allowInsecureHttp: true,
  persistence: false,
  sessionStartEvent: false,
  logger: null,
});
for (let i = 0; i < 3; i++) {
  client.track("cron_run", "nightly-job", { i });
}
