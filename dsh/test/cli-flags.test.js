import "../test-support/isolation.js";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";
import test from "node:test";
import { disposeHub, get, startHub, tempRoot } from "../test-support/hub-fixture.js";

const DSH_ROOT = fileURLToPath(new URL("..", import.meta.url));

function runCli(args, { url, identity = "global" } = {}) {
	return new Promise((resolve, reject) => {
		const child = spawn(process.execPath, ["bin/dsh-bridge.js", ...args], {
			cwd: DSH_ROOT,
			env: { ...process.env, DSH_BRIDGE_URL: url, DSH_BRIDGE_IDENTITY: identity },
			stdio: ["ignore", "pipe", "pipe"],
		});
		let stdout = "";
		let stderr = "";
		child.stdout.setEncoding("utf8");
		child.stderr.setEncoding("utf8");
		child.stdout.on("data", (chunk) => {
			stdout += chunk;
		});
		child.stderr.on("data", (chunk) => {
			stderr += chunk;
		});
		child.once("error", reject);
		child.once("close", (code) => resolve({ code, stdout, stderr }));
	});
}

test("send keeps flag values out of the message body", async (t) => {
	const { dir, dbPath } = tempRoot();
	const hub = await startHub(dbPath);
	disposeHub(t, () => hub, dir);

	const run = await runCli(
		[
			"send",
			"target-agent",
			"hello world",
			"--from",
			"cli-sender",
			"--registry-url",
			hub.url,
		],
		{ url: hub.url },
	);
	assert.equal(run.code, 0, run.stderr);
	const printed = JSON.parse(run.stdout.trim());
	assert.ok(printed.messageId);

	const stored = await get(hub.url, `/channel/messages/${printed.messageId}`);
	assert.equal(stored.status, 200);
	assert.equal(stored.body.content, "hello world");
	assert.equal(stored.body.fromAgentId, "cli-sender");
	assert.equal(stored.body.toAgentId, "target-agent");
});

test("inbox positional agentId is not polluted by flag values", async (t) => {
	const { dir, dbPath } = tempRoot();
	const hub = await startHub(dbPath);
	disposeHub(t, () => hub, dir);

	const run = await runCli(
		["inbox", "agent-one", "--pendingOnly", "false", "--limit", "1", "--registry-url", hub.url],
		{ url: hub.url },
	);
	assert.equal(run.code, 0, run.stderr);
	const view = JSON.parse(run.stdout.trim());
	assert.equal(view.agentId, "agent-one");
});
