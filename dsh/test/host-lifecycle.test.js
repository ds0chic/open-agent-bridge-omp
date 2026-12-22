import "../test-support/isolation.js";
import assert from "node:assert/strict";
import { createServer } from "node:net";
import test from "node:test";
import { apply, configFor, disposePlugin, fakeAgent, fakeCtx, sleep, startRustHub, waitFor } from "../test-support/host-harness.js";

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

function mount(port, agents = []) {
	const ctx = fakeCtx(agents, configFor({ url: `http://127.0.0.1:${port}` }), { settings: true });
	apply(ctx);
	return ctx;
}

test("recovers when the hub appears after the initial fast retries", async () => {
	const port = await freePort();
	const ctx = mount(port);
	let hub;
	try {
		// Far past an initial short retry budget (~7.7s in the activation path).
		await sleep(9_000);
		hub = await startRustHub({ port });
		await waitFor(hub.ready, { label: "late hub recovery", timeout: 10_000 });
	} finally {
		await disposePlugin(ctx);
		await hub?.close();
	}
});

test("disposal stops the retry loop, so a later hub is never attached", async () => {
	const port = await freePort();
	const ctx = mount(port);
	await disposePlugin(ctx);
	const hub = await startRustHub({ port });
	try {
		await sleep(2_000);
		assert.equal(hub.connections.size, 0, "a disposed plugin connected to the hub");
	} finally {
		await hub.close();
	}
});

test("reconnects to a restarted hub and still delivers", async () => {
	const port = await freePort();
	const agent = fakeAgent("sess-restart");
	let hub = await startRustHub({ port });
	const ctx = mount(port, [agent]);
	try {
		await waitFor(hub.ready, { label: "initial connect", timeout: 5_000 });
		await hub.close();
		await sleep(300);

		hub = await startRustHub({ port });
		await waitFor(hub.ready, { label: "reconnect after hub restart", timeout: 10_000 });
		const { messageId } = hub.deliver({ toAgentId: "sess-restart", content: "after the restart" });
		await waitFor(() => hub.acksFor(messageId).length > 0, { label: "receipt at the new hub" });
		assert.equal(agent.calls.length, 1);
	} finally {
		await disposePlugin(ctx);
		await hub.close();
	}
});

test("disposal stops ACK work: a restored ACK path sees no late accepted receipt", async () => {
	const agent = fakeAgent("sess-shutdown", { followup: () => {} });
	const hub = await startRustHub();
	const ctx = mount(hub.port, [agent]);
	try {
		await waitFor(hub.ready, { label: "plugin handshake", timeout: 5_000 });
		hub.failAcks = true;
		const { messageId } = hub.deliver({ toAgentId: "sess-shutdown", content: "no late ack" });
		await waitFor(() => hub.ackAttempts >= 1, { label: "failed ack attempt" });
		assert.equal(agent.calls.length, 1);

		await disposePlugin(ctx);
		hub.failAcks = false;
		await sleep(1_200); // past the first ACK retry delay
		assert.deepEqual(hub.acksFor(messageId), [], "a disposed plugin wrote a late accepted receipt");
	} finally {
		await disposePlugin(ctx);
		await hub.close();
	}
});
