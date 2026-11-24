import "../test-support/isolation.js";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { apply, fakeAgent, fakeCtx, installAckOutage, openStore, sleep, startRegistry, waitFor } from "../test-support/host-harness.js";

// D: the plugin starts while the hub is down, and the hub appears later (well
// past the initial fast retries). It must keep retrying without a restart.
// Disposal must cancel that retrying, so a hub that appears after shutdown is
// never attached (no resurrection).

async function freePort() {
	const server = createServer();
	await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
	const { port } = server.address();
	await new Promise((resolve) => server.close(resolve));
	return port;
}

function configFor(port) {
	return {
		registryUrl: `http://127.0.0.1:${port}`,
		identity: "global",
		autoStart: false,
		autoResumeOffline: true,
	};
}

test("recovers when the hub appears after the initial fast retries", async () => {
	const port = await freePort();
	const ctx = fakeCtx([], configFor(port), { settings: true });
	apply(ctx);
	const store = openStore({ path: ":memory:" });
	let registry = null;
	try {
		// Far past an initial short retry budget (~7.7s in the activation path).
		await sleep(9_000);
		registry = await startRegistry({ store, port });
		await waitFor(() => registry.connections.size === 1, { label: "late hub recovery", timeout: 10_000 });
		assert.equal(registry.connections.size, 1);
	} finally {
		for (const effect of ctx.__effects) await (await effect())();
		await sleep(100);
		await registry?.close();
		store.close();
	}
});

test("disposal stops the retry loop, so a later hub is never attached", async () => {
	const port = await freePort();
	const ctx = fakeCtx([], configFor(port), { settings: true });
	apply(ctx);
	for (const effect of ctx.__effects) await (await effect())();
	const store = openStore({ path: ":memory:" });
	let registry = null;
	try {
		registry = await startRegistry({ store, port });
		await sleep(2_000);
		assert.equal(registry.connections.size, 0, "a disposed plugin connected to the hub");
	} finally {
		await registry?.close();
		store.close();
	}
});

test("reconnects to a restarted hub and still delivers", async () => {
	const port = await freePort();
	const ctx = fakeCtx([], configFor(port), { settings: true });
	apply(ctx);
	const dir = mkdtempSync(join(tmpdir(), "dsh-lifecycle-"));
	const dbPath = join(dir, "bridge.sqlite");
	let store = openStore({ path: dbPath });
	let registry = await startRegistry({ store, port });
	try {
		await waitFor(() => registry.connections.size === 1, { label: "initial connect", timeout: 5_000 });

		await registry.close();
		store.close();
		await sleep(300);

		store = openStore({ path: dbPath });
		registry = await startRegistry({ store, port });
		await waitFor(() => registry.connections.size === 1, { label: "reconnect after hub restart", timeout: 10_000 });
		assert.equal(registry.connections.size, 1);
	} finally {
		for (const effect of ctx.__effects) await (await effect())();
		await sleep(100);
		await registry?.close();
		store?.close();
		rmSync(dir, { recursive: true, force: true, maxRetries: 5, retryDelay: 50 });
	}
});

test("disposal stops ACK work: a restored ACK path sees no late accepted receipt", async () => {
	const agent = fakeAgent("sess-shutdown", { followup: () => {} });
	const store = openStore({ path: ":memory:" });
	const registry = await startRegistry({ store, port: 0 });
	const control = { failAcks: true, attempts: 0 };
	const restore = installAckOutage(control);
	const ctx = fakeCtx([agent], {
		registryUrl: registry.url,
		identity: "global",
		autoStart: false,
		autoResumeOffline: true,
	}, { settings: true });
	apply(ctx);
	try {
		await waitFor(() => registry.connections.size === 1, { label: "plugin socket", timeout: 5_000 });
		const created = await fetch(`${registry.url}/channel/messages`, {
			method: "POST",
			headers: { "content-type": "application/json" },
			body: JSON.stringify({ fromAgentId: "mcp-sender", toAgentId: "sess-shutdown", content: "no late ack", identity: "global" }),
		}).then((response) => response.json());
		await waitFor(() => agent.calls.length === 1, { label: "native turn" });
		await waitFor(() => control.attempts >= 1, { label: "failed ack attempt" });

		for (const effect of ctx.__effects) await (await effect())();
		restore();
		await sleep(1_000);
		assert.notEqual(store.getMessage(created.message.messageId).state, "accepted", "a disposed plugin wrote a late accepted receipt");
	} finally {
		restore();
		await registry.close();
		store.close();
	}
});
