import "../test-support/isolation.js";
import assert from "node:assert/strict";
import test from "node:test";
import {
	deliverFrame,
	fakeAgent,
	hubConnection,
	installAckOutage,
	postMessage,
	sleep,
	startHost,
	waitFor,
} from "../test-support/host-harness.js";

// C/F: an ACK lost in transit must not turn a hub replay (or a reconnect
// redelivery) into a second native turn. The accepted receipt must still land
// once the ACK path recovers.

test("hub replay after an ACK outage starts one native turn and lands one accepted receipt", async () => {
	// The shipped host API is synchronous void; use a sync fake for the real path.
	const agent = fakeAgent("sess-replay", { followup: () => {} });
	const control = { failAcks: true, attempts: 0 };
	const restore = installAckOutage(control);
	const host = await startHost({ agents: [agent] });
	try {
		const created = await postMessage(host.registry.url, {
			fromAgentId: "mcp-sender",
			toAgentId: "sess-replay",
			content: "deliver once",
			identity: "global",
			requiresAck: true,
		});
		const messageId = created.message.messageId;

		await waitFor(() => agent.calls.length === 1, { label: "first native turn" });
		await waitFor(() => control.attempts >= 1, { label: "failed ack attempt" });
		assert.notEqual(host.store.getMessage(messageId).state, "accepted");

		control.failAcks = false;
		deliverFrame(hubConnection(host.registry), { sessionId: "sess-replay", message: created.message });
		await waitFor(() => host.store.getMessage(messageId).state === "accepted", {
			label: "accepted after ACK path recovers",
			timeout: 3_000,
		});

		assert.equal(agent.calls.length, 1, "the hub replay started a second native turn");
		assert.equal(host.store.listAcks(messageId).filter((ack) => ack.state === "accepted").length, 1);
	} finally {
		restore();
		await host.stop();
	}
});

test("a lost ACK followed by a socket reconnect does not repeat the native turn", async () => {
	// The shipped host API is synchronous void; use a sync fake for the real path.
	const agent = fakeAgent("sess-reconnect", { followup: () => {} });
	const control = { failAcks: true, attempts: 0 };
	const restore = installAckOutage(control);
	const host = await startHost({ agents: [agent] });
	try {
		const created = await postMessage(host.registry.url, {
			fromAgentId: "mcp-sender",
			toAgentId: "sess-reconnect",
			content: "survive the reconnect",
			identity: "global",
			requiresAck: true,
		});
		const messageId = created.message.messageId;
		await waitFor(() => agent.calls.length === 1, { label: "first native turn" });
		await waitFor(() => control.attempts >= 1, { label: "failed ack attempt" });

		// The hub loses the socket (process/network drop); the plugin reconnects
		// and the hub redelivers the routed-but-unaccepted message.
		hubConnection(host.registry).close();
		control.failAcks = false;
		await waitFor(() => host.registry.connections.size === 1, { label: "plugin reconnect", timeout: 5_000 });
		await sleep(300);

		assert.equal(agent.calls.length, 1, "reconnect redelivery started a second native turn");
		assert.equal(host.store.getMessage(messageId).state, "accepted");
	} finally {
		restore();
		await host.stop();
	}
});
