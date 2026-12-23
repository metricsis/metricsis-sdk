// Compiles src/ twice (ES modules and CommonJS) with the pinned TypeScript, marks each
// output directory with its module type so Node reads it correctly, and bundles the
// ES module build into one minified file: what a page loads, and what the size limit
// (under 12 KB gzip, tests/bundle.test.mjs) is measured on.
import { spawnSync } from "node:child_process";
import { mkdirSync, rmSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { build } from "esbuild";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const tsc = join(root, "node_modules", "typescript", "bin", "tsc");

rmSync(join(root, "dist"), { recursive: true, force: true });
for (const [flavour, type] of [["esm", "module"], ["cjs", "commonjs"]]) {
  const run = spawnSync(process.execPath, [tsc, "-p", join(root, `tsconfig.${flavour}.json`)], {
    cwd: root,
    stdio: "inherit",
  });
  if (run.status !== 0) {
    process.exit(run.status ?? 1);
  }
  mkdirSync(join(root, "dist", flavour), { recursive: true });
  writeFileSync(join(root, "dist", flavour, "package.json"), JSON.stringify({ type }) + "\n");
}

await build({
  entryPoints: [join(root, "dist", "esm", "index.js")],
  outfile: join(root, "dist", "metricsis.min.mjs"),
  bundle: true,
  minify: true,
  format: "esm",
  target: "es2022",
  legalComments: "none",
  logLevel: "warning",
  // Names that only the SDK's own modules use (`_env` and `_backoff` are reachable from
  // tests, which use the unbundled build). Public names, such as the fields of an error or of
  // the callbacks' arguments, are not in this list.
  mangleProps: /^(_env|_backoff|pushFront|snapshot|needsProbe|appliedMs|retryRemaining|toJson|deviceJson|payloadJson|timeMs|sizeBytes|touched|clockRefused|usageWarning|timeOffsetMs|anomalies|requeue|deferred|interruptible|explicit|measuredAt|remeasureMs|warnMs|fromCheck|nextCheckAt|checkDue|recordCheck|checkFailed)$/,
});
