import "../test-support/isolation.js";
import assert from "node:assert/strict";
import test from "node:test";
import { fakeAgent, sleep, startHost, waitFor } from "../test-support/host-harness.js";

// C/F: an ACK lost in transit must not turn a repeated frame (or a reconnect)
// into a second native turn. The accepted receipt must still land once the ACK
// path recovers.

test("a repeated frame after an ACK outage starts one native turn and lands one accepted receipt", async () => {
	// The shipped host API is synchronous void; use a sync fake for the real path.
	const agent = fakeAgent("sess-replay", { followup: () => {} });
	const host = await startHost({ agents: [agent] });
	try {
		host.hub.fault = () => 503;
		const message = host.hub.deliver({ toAgentId: "sess-replay", content: "deliver once" });
		await waitFor(() => host.hub.ackAttempts >= 1, { label: "failed ack attempt" });
		assert.equal(agent.calls.length, 1);

		host.hub.fault = undefined;
		host.hub.redeliver(message);
		await waitFor(() => host.hub.acksFor(message.messageId).length > 0, { label: "accepted after ACK path recovers" });
		await sleep(100);

		assert.equal(agent.calls.length, 1, "the repeated frame started a second native turn");
		assert.deepEqual(host.hub.acksFor(message.messageId).map((ack) => ack.state), ["accepted"]);
	} finally {
		await host.stop();
	}
});

test("a lost ACK is reported after a socket reconnect without repeating the native turn", async () => {
	const agent = fakeAgent("sess-reconnect", { followup: () => {} });
	const host = await startHost({ agents: [agent] });
	try {
		host.hub.fault = () => 503;
		const message = host.hub.deliver({ toAgentId: "sess-reconnect", content: "survive the reconnect" });
		await waitFor(() => host.hub.ackAttempts >= 1, { label: "failed ack attempt" });

		// The hub loses the socket (process/network drop); the plugin reconnects
		// and reports the receipt under its new session token.
		host.hub.dropConnections();
		host.hub.fault = undefined;
		await waitFor(() => host.hub.acksFor(message.messageId).length > 0, { label: "receipt after reconnect", timeout: 5_000 });

		assert.equal(host.hub.hellos.length, 2);
		assert.equal(agent.calls.length, 1, "the reconnect started a second native turn");
		assert.deepEqual(host.hub.acksFor(message.messageId).map((ack) => ack.state), ["accepted"]);
	} finally {
		await host.stop();
	}
});
