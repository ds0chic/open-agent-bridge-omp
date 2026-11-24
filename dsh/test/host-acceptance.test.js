import "../test-support/isolation.js";
import assert from "node:assert/strict";
import test from "node:test";
import { fakeAgent, postMessage, startHost, waitFor } from "../test-support/host-harness.js";

// F: host acceptance is the real DSH Agent contract — `followup`/`steer`/`inject`
// are synchronous and void, and a rejected acceptance throws synchronously.
// The bridge may report `accepted` only after that call returned, with the native
// message id in the receipt; a throwing host must produce `failed`, never accepted.
// (The shipped Agent API exposes no async acceptance promise, so no async
// semantics are fabricated here.)

test("reports accepted only after the synchronous native call returns", async () => {
	let calls = 0;
	const agent = fakeAgent("sess-sync", {
		followup: () => {
			calls++;
			// A synchronous host acceptance returns before the bridge can ack.
			assert.equal(calls, 1);
		},
	});
	const host = await startHost({ agents: [agent] });
	try {
		const created = await postMessage(host.registry.url, {
			fromAgentId: "mcp-sender",
			toAgentId: "sess-sync",
			content: "accept once",
			identity: "global",
		});
		const messageId = created.message.messageId;
		await waitFor(() => host.store.getMessage(messageId).state === "accepted", { label: "accepted receipt" });

		const accepted = host.store.listAcks(messageId).filter((ack) => ack.state === "accepted");
		assert.equal(accepted.length, 1);
		assert.equal(agent.calls.length, 1);
		assert.match(accepted[0].detail, /followup/);
		assert.match(accepted[0].detail, /native /, "accepted receipt should carry the native message id");
		assert.equal(accepted[0].actorId, "sess-sync");
	} finally {
		await host.stop();
	}
});

test("reports failed (not accepted) when the native host throws synchronously", async () => {
	const agent = fakeAgent("sess-throw", {
		followup: () => {
			throw new Error("sync native rejection");
		},
	});
	const host = await startHost({ agents: [agent] });
	try {
		const created = await postMessage(host.registry.url, {
			fromAgentId: "mcp-sender",
			toAgentId: "sess-throw",
			content: "throw",
			identity: "global",
		});
		const messageId = created.message.messageId;
		await waitFor(() => host.store.getMessage(messageId).state === "failed", { label: "sync failed receipt" });
		const states = host.store.listAcks(messageId).map((ack) => ack.state);
		assert.equal(states.includes("accepted"), false, `receipts were: ${states.join(",")}`);
		assert.match(host.store.listAcks(messageId).find((ack) => ack.state === "failed").detail, /sync native rejection/);
	} finally {
		await host.stop();
	}
});
