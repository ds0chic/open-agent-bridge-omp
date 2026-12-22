// Shared side-effect isolation for DSH tests.
//
// Import this module FIRST in a test file, before any module that can evaluate
// plugin code:
//
//   import "../test-support/isolation.js";
//
// It creates a creator-owned temporary root and points every home environment
// variable at it, and clears the variables that select a Hub, so a test (or a
// child it spawns) can never reach the real HOME or a live Hub. No user config is
// read. On process exit it restores the original environment and removes only
// this module's own root; tests remain responsible for stopping their own
// children first.
import { mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const KEY = Symbol.for("open-agent-bridge.test.isolation");

if (!globalThis[KEY]) {
	const root = mkdtempSync(join(tmpdir(), "dsh-test-isolation-"));
	const home = join(root, "home");
	const dshHome = join(root, "dsh-home");
	const run = join(root, "run");
	const temp = join(root, "temp");
	for (const dir of [home, dshHome, run, temp]) mkdirSync(dir, { recursive: true });

	const env = {
		HOME: home,
		USERPROFILE: home,
		DSH_HOME: dshHome,
		XDG_RUNTIME_DIR: run,
		TMP: temp,
		TEMP: temp,
		DSH_BRIDGE_BACKEND: undefined,
		DSH_BRIDGE_URL: undefined,
		DSH_BRIDGE_IDENTITY: undefined,
		OAB_BACKEND_URL: undefined,
		OAB_PROFILE: undefined,
		OAB_SERVER_BIN: undefined,
		AGENT_BRIDGE_REGISTRY_URL: undefined,
		AGENT_BRIDGE_IDENTITY: undefined,
	};

	const apply = (entries) => {
		for (const [key, value] of entries) {
			if (value === undefined) delete process.env[key];
			else process.env[key] = value;
		}
	};
	const saved = Object.keys(env).map((key) => [key, process.env[key]]);
	apply(Object.entries(env));

	const cleanup = () => {
		apply(saved);
		rmSync(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 50 });
	};

	process.once("exit", cleanup);
	globalThis[KEY] = true;
}
