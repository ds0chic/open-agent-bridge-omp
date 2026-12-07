import "../test-support/isolation.js";
import assert from "node:assert/strict";
import test from "node:test";
import {
	buildRelaySource,
	buildRelayText,
	chooseMode,
	deliverToAgent,
	foldInbox,
	receiptState,
	reconcileReceipt,
} from "../lib/delivery.js";

// reconcileReceipt unrefs its poll timers: inside DSH the host keeps the event
// loop alive. Tests stand in for the host for as long as they run.
function hostLoop(t) {
	const timer = setInterval(() => {}, 1000);
	t.after(() => clearInterval(timer));
}

function fakeAgent({ status = "idle", events = [], nextTurn = [] } = {}) {
	const calls = [];
	const agent = {
		id: "sess-a",
		status,
		inbox: { nextTurn, nextStep: [] },
		session: { events, header: { seedLength: 0 } },
		calls,
		followup: (m) => calls.push(["followup", m]),
		steer: (m) => calls.push(["steer", m]),
		inject: (m) => calls.push(["inject", m]),
		whenIdle: async () => {},
	};
	return agent;
}

const createMessage = ({ text, source }) => ({ id: "native-1", content: [{ type: "text", text }], source });

test("buildRelayText carries a machine-readable header and the body", () => {
	const text = buildRelayText({
		messageId: "m1",
		conversationId: "c1",
		fromAgentId: "sess-a",
		fromAgentName: "Dev",
		content: "hello",
	});
	assert.match(text, /^<open-agent-bridge>\{.*"messageId":"m1".*"fromAgentId":"sess-a".*"fromAgentName":"Dev".*\}<\/open-agent-bridge>\n\nhello$/);
	const source = buildRelaySource({ messageId: "m1", conversationId: "c1", fromAgentId: "sess-a" });
	assert.equal(source.kind, "open-agent-bridge");
	assert.equal(source.senderSessionId, "sess-a");
});

test("chooseMode only allows steer/inject on a running agent", () => {
	assert.deepEqual(chooseMode({ status: "running" }, "steer"), { mode: "steer", downgradedFrom: undefined });
	assert.deepEqual(chooseMode({ status: "idle" }, "steer"), { mode: "followup", downgradedFrom: "steer" });
	assert.deepEqual(chooseMode({ status: "idle" }, undefined), { mode: "followup", downgradedFrom: undefined });
});

test("deliverToAgent calls the requested native method", () => {
	const idle = fakeAgent();
	assert.equal(deliverToAgent(idle, { messageId: "m1", content: "x", mode: "followup" }, { createMessage }).mode, "followup");
	assert.equal(idle.calls[0][0], "followup");
	assert.match(idle.calls[0][1].content[0].text, /<open-agent-bridge>/);

	const running = fakeAgent({ status: "running" });
	assert.equal(deliverToAgent(running, { messageId: "m2", content: "y", mode: "steer" }, { createMessage }).mode, "steer");
	assert.equal(running.calls[0][0], "steer");

	const downgraded = deliverToAgent(idle, { messageId: "m3", content: "z", mode: "inject" }, { createMessage });
	assert.equal(downgraded.mode, "followup");
	assert.equal(downgraded.downgradedFrom, "inject");
});

test("foldInbox reports claimed and discarded ids from splices", () => {
	const events = [
		{
			type: "agent/inbox/spliced",
			data: { target: "next-turn", start: 0, removedCount: 1, inserted: [], outcome: "claimed" },
		},
		{
			type: "agent/inbox/spliced",
			data: { target: "next-turn", start: 0, removedCount: 1, inserted: [], outcome: "canceled" },
		},
	];
	// Messages that were removed must have been inserted first; replay an insertion.
	const withInsert = [
		{ type: "agent/inbox/spliced", data: { target: "next-turn", start: 0, removedCount: 0, inserted: [{ id: "m1" }, { id: "m2" }] } },
		...events,
	];
	const folded = foldInbox(withInsert);
	assert.deepEqual([...folded.claimed], ["m1"]);
	assert.deepEqual([...folded.discarded], ["m2"]);
});

test("receiptState reads the live inbox and the folded event log", () => {
	const agent = fakeAgent({ nextTurn: [{ id: "pending-1" }] });
	assert.equal(receiptState(agent, "pending-1"), "pending");
	agent.session.events = [
		{ type: "agent/inbox/spliced", data: { target: "next-turn", start: 0, removedCount: 0, inserted: [{ id: "claimed-1" }] } },
		{ type: "agent/inbox/spliced", data: { target: "next-turn", start: 0, removedCount: 1, inserted: [], outcome: "claimed" } },
	];
	assert.equal(receiptState(agent, "claimed-1"), "claimed");
	assert.equal(receiptState(agent, "nope"), "unknown");
});

test("reconcileReceipt reports claimed then settled", async (t) => {
	hostLoop(t);
	const agent = fakeAgent();
	const seen = [];
	const pending = reconcileReceipt({
		agent,
		messageId: "m1",
		pollMs: 5,
		timeoutMs: 500,
		onState: (state) => seen.push(state),
	});
	// The inbox claims the message on the next tick, then the turn settles.
	setTimeout(() => {
		agent.session.events = [
			{ type: "agent/inbox/spliced", data: { target: "next-turn", start: 0, removedCount: 0, inserted: [{ id: "m1" }] } },
			{ type: "agent/inbox/spliced", data: { target: "next-turn", start: 0, removedCount: 1, inserted: [], outcome: "claimed" } },
		];
	}, 10);
	assert.equal(await pending, "settled");
	assert.deepEqual(seen, ["claimed", "settled"]);
});

test("reconcileReceipt gives up quietly when the inbox never shows the message", async (t) => {
	hostLoop(t);
	const agent = fakeAgent();
	const seen = [];
	const state = await reconcileReceipt({ agent, messageId: "ghost", pollMs: 5, timeoutMs: 40, onState: (s) => seen.push(s) });
	assert.equal(state, "pending");
	assert.deepEqual(seen, []);
});
