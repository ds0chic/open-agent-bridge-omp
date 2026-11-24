import "../test-support/isolation.js";
import assert from "node:assert/strict";
import test from "node:test";
import { openStore } from "../lib/core/store.js";

function newStore() {
	return openStore({ path: ":memory:" });
}

test("createMessage is idempotent and opens a conversation", () => {
	const store = newStore();
	const first = store.createMessage({
		messageId: "m1",
		conversationId: "c1",
		fromAgentId: "a",
		toAgentId: "b",
		content: "hello",
	});
	assert.equal(first.created, true);
	assert.equal(first.message.state, "queued");
	assert.equal(store.getConversation("c1").lastMessageAt, first.message.createdAt);

	const again = store.createMessage({ messageId: "m1", conversationId: "c1", fromAgentId: "a", content: "changed" });
	assert.equal(again.created, false);
	assert.equal(again.message.content, "hello");
	store.close();
});

test("receipts advance monotonically and failures are terminal", () => {
	const store = newStore();
	store.createMessage({ messageId: "m1", conversationId: "c1", fromAgentId: "a", toAgentId: "b", content: "x" });
	store.addAck({ messageId: "m1", state: "routed" });
	store.addAck({ messageId: "m1", state: "accepted", actorId: "b" });
	store.addAck({ messageId: "m1", state: "routed" }); // stale, must not downgrade
	assert.equal(store.getMessage("m1").state, "accepted");
	store.addAck({ messageId: "m1", state: "claimed", actorId: "b" });
	assert.equal(store.getMessage("m1").state, "claimed");
	store.addAck({ messageId: "m1", state: "failed", detail: "boom" });
	assert.equal(store.getMessage("m1").state, "failed");
	assert.deepEqual(
		store.listAcks("m1").map((ack) => ack.state),
		["queued", "routed", "accepted", "routed", "claimed", "failed"],
	);
	store.close();
});

test("inbox applies the identity wall, skips own messages, and read hides them", () => {
	const store = newStore();
	store.createMessage({ messageId: "m1", conversationId: "c1", fromAgentId: "peer", toAgentId: "me", content: "a", identity: "ticket" });
	store.createMessage({ messageId: "m2", conversationId: "c1", fromAgentId: "peer", toAgentId: "me", content: "b", identity: "global" });
	store.createMessage({ messageId: "m3", conversationId: "c2", fromAgentId: "me", toAgentId: "peer", content: "mine", identity: "ticket" });

	const ticket = store.inbox("me", { identity: "ticket" });
	assert.equal(ticket.count, 1);
	assert.equal(ticket.conversations[0].messages.length, 1);
	assert.equal(ticket.conversations[0].messages[0].messageId, "m1");

	assert.equal(store.inbox("me", { identity: "global" }).conversations[0].messages[0].messageId, "m2");

	store.read("me", { identity: "ticket" });
	assert.equal(store.inbox("me", { identity: "ticket" }).count, 0);
	assert.equal(store.getMessage("m1").state, "read");
	store.close();
});

test("queued() only returns messages that were never routed", () => {
	const store = newStore();
	store.createMessage({ messageId: "m1", conversationId: "c1", fromAgentId: "a", toAgentId: "b", content: "x" });
	store.createMessage({ messageId: "m2", conversationId: "c1", fromAgentId: "a", toAgentId: "b", content: "y" });
	store.addAck({ messageId: "m2", state: "routed" });
	assert.deepEqual(store.queued().map((m) => m.messageId), ["m1"]);
	assert.deepEqual(store.queued(10, "other"), []);
	store.close();
});

test("registerSession upserts identity, catalog and status without losing createdAt", () => {
	const store = newStore();
	const first = store.registerSession({ agentId: "s1", name: "one", identity: "dev", catalog: ["s1"], status: "online" });
	store.registerSession({ agentId: "s1", name: "two", identity: "dev", catalog: ["s1", "s2"], status: "offline", pid: 7 });
	const second = store.getSession("s1");
	assert.equal(second.name, "two");
	assert.deepEqual(second.catalog, ["s1", "s2"]);
	assert.equal(second.status, "offline");
	assert.equal(second.createdAt, first.createdAt);
	assert.equal(store.listSessions({ includeOffline: false }).length, 0);
	store.close();
});
