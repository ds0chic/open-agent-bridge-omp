// Shared side-effect isolation for DSH tests.
//
// Import this module FIRST in a test file, before any module that can evaluate
// plugin/store/core code:
//
//   import "../test-support/isolation.js";
//
// It creates a creator-owned temporary root and points every default-path and
// home environment variable at it, so a test (or a child it spawns) can never
// read/write the real HOME/.dsh-open-agent-bridge or the reviewer-owned
// default SQLite group. No user config is read. On process exit it restores the
// original environment and removes only this module's own root; tests remain
// responsible for stopping their own children first.
import { mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const KEY = Symbol.for("open-agent-bridge.test.isolation");

if (!globalThis[KEY]) {
	const root = mkdtempSync(join(tmpdir(), "dsh-test-isolation-"));
	const home = join(root, "home");
	const bridge = join(root, "bridge");
	const dshHome = join(root, "dsh-home");
	const run = join(root, "run");
	const temp = join(root, "temp");
	for (const dir of [home, bridge, dshHome, run, temp]) mkdirSync(dir, { recursive: true });

	const env = {
		DSH_OPEN_AGENT_BRIDGE_DIR: bridge,
		DSH_BRIDGE_BACKEND: "standalone",
		HOME: home,
		USERPROFILE: home,
		DSH_HOME: dshHome,
		XDG_RUNTIME_DIR: run,
		TMP: temp,
		TEMP: temp,
	};

	const saved = new Map();
	for (const [key, value] of Object.entries(env)) {
		saved.set(key, process.env[key]);
		process.env[key] = value;
	}

	const cleanup = () => {
		for (const [key, value] of saved) {
			if (value === undefined) delete process.env[key];
			else process.env[key] = value;
		}
		rmSync(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 50 });
	};

	process.once("exit", cleanup);
	globalThis[KEY] = { root, env, cleanup };
}

export const ISOLATION_ROOT = globalThis[KEY].root;
export const ISOLATION_ENV = Object.freeze({ ...globalThis[KEY].env });
