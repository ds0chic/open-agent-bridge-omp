import "../test-support/isolation.js";
import assert from "node:assert/strict";
import test from "node:test";
import { deliverFrame, fakeAgent, hubConnection, postMessage, startHost, waitFor } from "../test-support/host-harness.js";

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

test("r3-08: releases agent reference after reconciliation settles while keeping duplicate-frame idempotency", async () => {
	let target = fakeAgent("sess-r308");
	const ref = new WeakRef(target);
	const host = await startHost({ agents: [target] });
	try {
		const created = await postMessage(host.registry.url, {
			fromAgentId: "mcp-sender",
			toAgentId: "sess-r308",
			content: "settle-and-release",
			identity: "global",
		});
		const messageId = created.message.messageId;
		await waitFor(() => host.store.getMessage(messageId).state === "accepted", { label: "accepted" });
		const nativeId = target.calls[0][1].id;
		target.session.events = [
			{ type: "agent/inbox/spliced", data: { target: "next-turn", start: 0, removedCount: 0, inserted: [{ id: nativeId }] } },
			{ type: "agent/inbox/spliced", data: { target: "next-turn", start: 0, removedCount: 1, inserted: [], outcome: "claimed" } },
		];
		await waitFor(
			() => host.store.listAcks(messageId).some((a) => a.state === "settled"),
			{ label: "settled receipt" },
		);
		assert.equal(target.calls.length, 1);

		// Duplicate frame after settlement still ACKs accepted without invoking native delivery again
		deliverFrame(hubConnection(host.registry), { sessionId: "sess-r308", message: created.message });
		await new Promise((r) => setTimeout(r, 40));
		assert.equal(target.calls.length, 1);

		// Remove from host's live agent map and drop strong test reference
		host.ctx.__live.delete("sess-r308");
		target = null;
		if (typeof global.gc === "function") {
			global.gc();
			await new Promise((r) => setTimeout(r, 30));
			global.gc();
			assert.equal(ref.deref(), undefined, "disposed agent was retained by knownAccepted");
		}
	} finally {
		await host.stop();
	}
});
