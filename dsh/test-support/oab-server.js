// The real `oab-server` for the tests that check the plugin, and the stand-in,
// against it. A named profile keeps the Hub off the machine's other sessions
// and Tailscale; `isolation.js` gives it a private HOME.
import "./isolation.js";
import { spawn } from "node:child_process";
import { existsSync } from "node:fs";
import { homedir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { freePort, waitFor } from "./host-harness.js";

export const PROFILE = "dsh-test";

const configured = process.env.OAB_TEST_SERVER_BIN;
export const serverBinary = resolve(configured
	?? fileURLToPath(new URL(`../../backend/target/debug/oab-server${process.platform === "win32" ? ".exe" : ""}`, import.meta.url)));
const missing = existsSync(serverBinary) ? undefined
	: `no oab-server at ${serverBinary}; run \`cargo build -p oab-server\` in backend/ or set OAB_TEST_SERVER_BIN`;
// A machine without Rust may skip these tests. CI, or a binary that was named, may not.
if (missing && (configured || process.env.CI)) throw new Error(missing);

/** Test options: skips the test when there is no server to run. */
export const needsServer = { skip: missing, timeout: 90_000 };

/** The database of the test profile. */
export const databasePath = () => join(homedir(), ".open-agent-bridge", "profiles", PROFILE, "registry-v2.sqlite");

export async function healthOf(url) {
	const response = await fetch(`${url}/health`).catch(() => undefined);
	return response?.ok ? response.json() : undefined;
}

/** Start a Hub that no plugin owns. */
export async function startOabServer(port) {
	port ??= await freePort();
	const child = spawn(serverBinary, ["--headless", "--profile", PROFILE, "--host", "127.0.0.1", "--port", String(port)], { stdio: ["ignore", "ignore", "pipe"] });
	let log = "";
	child.stderr.on("data", (chunk) => { log = (log + chunk).slice(-4_000); });
	const exited = new Promise((resolve) => child.once("close", resolve));
	const hub = {
		port, profile: PROFILE, url: `http://127.0.0.1:${port}`,
		async close(signal = "SIGTERM") {
			child.kill(signal);
			await exited;
		},
	};
	try {
		await waitFor(() => {
			if (child.exitCode !== null) throw new Error(`oab-server exited with ${child.exitCode}: ${log}`);
			return healthOf(hub.url);
		}, { label: () => `oab-server health: ${log}`, timeout: 30_000 });
	} catch (error) {
		await hub.close("SIGKILL");
		throw error;
	}
	return hub;
}
