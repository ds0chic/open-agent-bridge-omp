import "../test-support/isolation.js";
import assert from "node:assert/strict";
import test from "node:test";
import { apply, disposePlugin, fakeAgent, fakeCtx, startHost, startRustHub, waitFor } from "../test-support/host-harness.js";

test("a delivered message becomes native agent input and reports accepted", async () => {
	const agent = fakeAgent("sess-a");
	const host = await startHost({ agents: [agent] });
	try {
		const { messageId, conversationId } = host.hub.deliver({ toAgentId: "sess-a", content: "do the thing" });
		await waitFor(() => host.hub.acksFor(messageId).length === 1, { label: "accepted ack" });
		assert.deepEqual(agent.calls.map(([kind]) => kind), ["followup"]);
		assert.match(agent.calls[0][1].content[0].text, /do the thing/);
		assert.match(agent.calls[0][1].content[0].text, /<open-agent-bridge>/);
		const [ack] = host.hub.acksFor(messageId);
		assert.deepEqual([ack.state, ack.actorId, ack.conversationId], ["accepted", "sess-a", conversationId]);
	} finally {
		await host.stop();
	}
});

test("steer is downgraded to followup when the target is idle", async () => {
	const agent = fakeAgent("sess-idle", { status: "idle" });
	const host = await startHost({ agents: [agent] });
	try {
		const { messageId } = host.hub.deliver({ toAgentId: "sess-idle", content: "interrupt!", mode: "steer" });
		await waitFor(() => host.hub.acksFor(messageId).length === 1, { label: "accepted ack" });
		assert.equal(agent.calls[0][0], "followup");
		assert.match(host.hub.acksFor(messageId)[0].detail, /downgraded from steer/);
	} finally {
		await host.stop();
	}
});

test("bridge_send_agent_message uses the calling session as sender", async () => {
	const me = fakeAgent("sess-me");
	const peer = fakeAgent("sess-peer");
	const host = await startHost({ agents: [me, peer] });
	try {
		const result = await host.tool("bridge_send_agent_message").execute({ to: "sess-peer", content: "hi peer" }, { agent: me });
		const stored = host.hub.messages.find((message) => message.messageId === result.messageId);
		assert.equal(stored.fromAgentId, "sess-me");
		assert.equal(stored.toAgentId, "sess-peer");
		await waitFor(() => peer.calls.length === 1, { label: "peer delivery" });

		const view = await host.tool("bridge_inbox").execute({}, { agent: peer });
		assert.equal(view.conversations[0].messages[0].content, "hi peer");
		assert.equal(view.conversations[0].replyWith.toAgentId, "sess-me");
	} finally {
		await host.stop();
	}
});

test("a host without settings support reaches the Hub named by the environment", async () => {
	const hub = await startRustHub();
	process.env.DSH_BRIDGE_URL = hub.url;
	const ctx = fakeCtx([fakeAgent("sess-env")]);
	try {
		apply(ctx);
		await waitFor(hub.ready, { label: "plugin handshake" });
		assert.deepEqual(hub.hellos[0].sessions, ["sess-env"]);
	} finally {
		delete process.env.DSH_BRIDGE_URL;
		await disposePlugin(ctx);
		await hub.close();
	}
});
