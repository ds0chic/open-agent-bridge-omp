import "../test-support/isolation.js";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { rmSync } from "node:fs";
import { fileURLToPath } from "node:url";
import test from "node:test";
import {
	get,
	reserveTcpPort,
	startHub,
	tempRoot,
	waitFor,
} from "../test-support/hub-fixture.js";

const DSH_ROOT = fileURLToPath(new URL("..", import.meta.url));
const RECOVERY_TIMEOUT_MS = 35_000;

/**
 * Real stdio adapter process. It registers itself on startup and heartbeats
 * every 30 s; a hub that is initially down (or a hub restarted with a fresh DB)
 * must not leave it permanently unregistered or silent about the failure.
 */
function spawnAdapter(url) {
	const child = spawn(process.execPath, ["bin/dsh-bridge.js", "mcp"], {
		cwd: DSH_ROOT,
		env: { ...process.env, DSH_BRIDGE_URL: url, DSH_BRIDGE_IDENTITY: "global" },
		stdio: ["pipe", "pipe", "pipe"],
	});
	let stderr = "";
	child.stderr.setEncoding("utf8");
	child.stderr.on("data", (chunk) => {
		stderr += chunk;
	});
	return { child, stderr: () => stderr };
}

function adapterId(child) {
	return `mcp-${child.pid}`;
}

async function hasAdapter(url, agentId) {
	const response = await get(url, "/agents?identity=global");
	return response.body.some((agent) => agent.agentId === agentId);
}

test("stdio adapter reports startup failure and registers once the hub appears", async (t) => {
	const { dir, dbPath } = tempRoot("dsh-mcp-start-");
	const port = await reserveTcpPort();
	const url = `http://127.0.0.1:${port}`;
	const adapter = spawnAdapter(url);
	let hub;
	t.after(async () => {
		adapter.child.kill();
		await hub?.close();
		rmSync(dir, { recursive: true, force: true, maxRetries: 5, retryDelay: 50 });
	});

	// Observe an actual failed attempt before launching the Hub. A fixed
	// delay can expire before the adapter even starts on a loaded runner.
	await waitFor(() => /bridge|register|connect|failed|error/i.test(adapter.stderr()), {
		timeout: RECOVERY_TIMEOUT_MS,
		label: "adapter reports its startup registration failure",
	});
	hub = await startHub(dbPath, port);

	let registered = false;
	try {
		await waitFor(() => hasAdapter(url, adapterId(adapter.child)), {
			timeout: RECOVERY_TIMEOUT_MS,
			label: "adapter registration after hub start",
		});
		registered = true;
	} catch {
		registered = false;
	}

	assert.ok(registered, "adapter must re-register after the hub appears");
	assert.match(adapter.stderr(), /bridge|register|connect|failed|error/i);
});

test("stdio adapter re-registers after the hub restarts with a fresh DB", async (t) => {
	const first = tempRoot("dsh-mcp-restart-a-");
	const second = tempRoot("dsh-mcp-restart-b-");
	const port = await reserveTcpPort();
	const url = `http://127.0.0.1:${port}`;
	let hub = await startHub(first.dbPath, port);
	const adapter = spawnAdapter(url);
	t.after(async () => {
		adapter.child.kill();
		await hub?.close();
		rmSync(first.dir, { recursive: true, force: true, maxRetries: 5, retryDelay: 50 });
		rmSync(second.dir, { recursive: true, force: true, maxRetries: 5, retryDelay: 50 });
	});

	await waitFor(() => hasAdapter(url, adapterId(adapter.child)), {
		timeout: RECOVERY_TIMEOUT_MS,
		label: "initial adapter registration",
	});
	await hub.close();
	hub = await startHub(second.dbPath, port);

	let reRegistered = false;
	try {
		await waitFor(() => hasAdapter(url, adapterId(adapter.child)), {
			timeout: RECOVERY_TIMEOUT_MS,
			label: "adapter re-registration after hub restart",
		});
		reRegistered = true;
	} catch {
		reRegistered = false;
	}

	assert.ok(reRegistered, "adapter must re-register after the hub restarts with a fresh DB");
	assert.match(adapter.stderr(), /bridge|register|connect|failed|error/i);
});
