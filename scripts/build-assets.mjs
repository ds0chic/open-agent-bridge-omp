// Copy the non-TypeScript client assets into dist/ after `tsc`.
//
// These files are loaded by their host agents at runtime (OpenCode plugin and
// OMP extension), so they must sit next to the compiled JS. A Node script
// keeps `npm run build` portable: the previous shell chain used POSIX
// `cp`/`mkdir -p`, which `cmd.exe` rejects on Windows.
import { copyFileSync, mkdirSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("..", import.meta.url));

const assets = [
  ["src/client/opencode-plugin/agent-bridge.ts", "dist/client/opencode-plugin/agent-bridge.ts"],
  ["src/client/opencode-plugin/tui.ts", "dist/client/opencode-plugin/tui.ts"],
  ["src/client/opencode-plugin/package.json", "dist/client/opencode-plugin/package.json"],
  ["src/client/omp-extension/agent-bridge.ts", "dist/client/omp-extension/agent-bridge.ts"],
];

for (const [from, to] of assets) {
  const src = join(root, from);
  const dest = join(root, to);
  mkdirSync(dirname(dest), { recursive: true });
  copyFileSync(src, dest);
}
