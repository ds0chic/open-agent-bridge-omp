import "../test-support/isolation.js";
import assert from "node:assert/strict";
import test from "node:test";
import { fakeAgent, sleep, startHost, waitFor } from "../test-support/host-harness.js";

// F: host acceptance is the real DSH Agent contract — `followup`/`steer`/`inject`
// are synchronous and void, and a rejected acceptance throws synchronously.
// The bridge may report `accepted` only after that call returned, with the native
// message id in the receipt; a throwing host must produce `failed`, never accepted.
// (The shipped Agent API exposes no async acceptance promise, so no async
// semantics are fabricated here.)

test("reports accepted only after the synchronous native call returns", async () => {
	let host;
	const acksDuringCall = [];
	const agent = fakeAgent("sess-sync", { followup: () => { acksDuringCall.push(host.hub.ackAttempts); } });
	host = await startHost({ agents: [agent] });
	try {
		const { messageId } = host.hub.deliver({ toAgentId: "sess-sync", content: "accept once" });
		await waitFor(() => host.hub.acksFor(messageId).length > 0, { label: "accepted receipt" });

		const acks = host.hub.acksFor(messageId);
		assert.deepEqual(acks.map((ack) => ack.state), ["accepted"]);
		assert.deepEqual(acksDuringCall, [0]);
		assert.equal(agent.calls.length, 1);
		assert.match(acks[0].detail, /followup/);
		assert.match(acks[0].detail, /native /, "accepted receipt should carry the native message id");
		assert.equal(acks[0].actorId, "sess-sync");
	} finally {
		await host.stop();
	}
});

test("never reports accepted when the native host throws synchronously", async () => {
	// V4 cannot prove that nothing was inserted, so it reports the outcome unknown.
	for (const [legacy, state] of [[false, "unknown"], [true, "failed"]]) {
		const agent = fakeAgent("sess-throw", {
			followup: () => {
				throw new Error("sync native rejection");
			},
		});
		const host = await startHost({ agents: [agent], legacy });
		try {
			const { messageId } = host.hub.deliver({ toAgentId: "sess-throw", content: "throw" });
			await waitFor(() => host.hub.acksFor(messageId).length > 0, { label: "rejection receipt" });
			const acks = host.hub.acksFor(messageId);
			assert.deepEqual(acks.map((ack) => ack.state), [state]);
			assert.match(acks[0].detail, /sync native rejection/);
		} finally {
			await host.stop();
		}
	}
});

test("r3-08: releases agent reference after reconciliation settles while keeping duplicate-frame idempotency", async () => {
	let target = fakeAgent("sess-r308");
	const ref = new WeakRef(target);
	const settled = Promise.withResolvers();
	target.whenIdle = async () => settled.resolve();
	const host = await startHost({ agents: [target] });
	try {
		const message = host.hub.deliver({ toAgentId: "sess-r308", content: "settle-and-release" });
		await waitFor(() => host.hub.acksFor(message.messageId).length === 1, { label: "accepted" });
		const nativeId = target.calls[0][1].id;
		target.session.events = [
			{ type: "agent/inbox/spliced", data: { target: "next-turn", start: 0, removedCount: 0, inserted: [{ id: nativeId }] } },
			{ type: "agent/inbox/spliced", data: { target: "next-turn", start: 0, removedCount: 1, inserted: [], outcome: "claimed" } },
		];
		await settled.promise;
		await sleep(30);

		// A duplicate frame after settlement does not invoke native delivery again,
		// and `claimed`/`settled` never reach the Hub as receipts.
		host.hub.redeliver(message);
		await sleep(40);
		assert.equal(target.calls.length, 1);
		assert.deepEqual(host.hub.acksFor(message.messageId).map((ack) => ack.state), ["accepted"]);

		// Remove from host's live agent map and drop strong test reference
		host.ctx.__live.delete("sess-r308");
		host.hub.dropConnections(); // the lease holds the agent until it is replaced
		target = null;
		if (typeof global.gc === "function") {
			await waitFor(() => {
				global.gc();
				return ref.deref() === undefined;
			}, { label: "release of the disposed agent" });
		}
	} finally {
		await host.stop();
	}
});
