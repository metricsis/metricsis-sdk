// Compiles src/ twice (ES modules and CommonJS) with the pinned TypeScript, then
// marks each output directory with its module type so Node reads it correctly.
import { spawnSync } from "node:child_process";
import { mkdirSync, rmSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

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
