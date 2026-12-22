// The real plugin against the real `oab-server`. Only the DSH host is a fake.
import { databasePath, healthOf, needsServer, PROFILE, serverBinary, startOabServer } from "../test-support/oab-server.js";
import assert from "node:assert/strict";
import { readdirSync } from "node:fs";
import { dirname } from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";
import { apply, configFor, disposePlugin, fakeAgent, fakeCtx, freePort, waitFor } from "../test-support/host-harness.js";

function mount(port, agents, overrides) {
	const ctx = fakeCtx(agents, configFor({ url: `http://127.0.0.1:${port}` }, { profile: PROFILE, ...overrides }), { settings: true });
	apply(ctx);
	const call = (name, agent, args, callId) => ctx.__tools.find((tool) => tool.name === name).execute(args, { agent, callId });
	return {
		ctx,
		stop: () => disposePlugin(ctx),
		/** Resolves when the Hub accepts writes from the session. Marking no message read is a write without effect. */
		async ready(agent) {
			let last;
			await waitFor(() => call("bridge_clear", agent, { messageIds: [] }).catch((error) => { last = error; }),
				{ label: () => `${agent.id} on the Hub: ${last?.message}; ${ctx.__warnings.at(-1)}`, timeout: 40_000 });
		},
		list: (agent, args = {}) => call("bridge_list_agents", agent, args),
		send: (agent, args, callId) => call("bridge_send_agent_message", agent, args, callId),
		reply: (agent, args) => call("bridge_reply", agent, args),
		inbox: (agent) => call("bridge_inbox", agent, {}),
		clear: (agent, args) => call("bridge_clear", agent, args),
		/** Every receipt of one message as [state, actor, detail], once `state` is among them.
		 *  Sorted: the Hub may record a receipt before its own note of the handover. */
		async receipts(agent, messageId, state) {
			let trail;
			await waitFor(async () => {
				const { receipts } = await call("bridge_receipts", agent, { messageId });
				trail = receipts.map((receipt) => [receipt.state, receipt.actorId, receipt.detail.replace(/native [0-9a-f-]{36}$/, "native ID")]);
				return trail.some(([recorded]) => recorded === state);
			}, { label: () => `${state} receipt; got ${JSON.stringify(trail)}; ${ctx.__warnings.at(-1)}` });
			return trail.sort();
		},
	};
}

const texts = (agent) => agent.calls.map(([kind, message]) => [kind, message.content[0].text.split("\n").at(-1)]);
const ROUTED = ["delivered_to_bridge", "hub", "routed to DSH WebSocket"];

test("an auto-started Hub carries a conversation and stops with the plugin", needsServer, async () => {
	const port = await freePort();
	const url = `http://127.0.0.1:${port}`;
	const me = fakeAgent("sess-me");
	const peer = fakeAgent("会话:b% !*", { status: "running" }); // needs the encoded ID header
	process.env.OAB_SERVER_BIN = serverBinary;
	const dsh = mount(port, [me, peer], { autoStart: true });
	try {
		await dsh.ready(me);
		await dsh.ready(peer);
		const { hub: { pid }, wsConnections } = await healthOf(url);
		assert.equal(wsConnections, 1);

		const row = { project: "", identity: "global", kind: "dsh", bridgeState: "online", sendable: true };
		const rows = (await dsh.list(me)).map(({ lifecycle, ...rest }) => ({ ...rest, state: lifecycle.state }));
		assert.deepEqual(rows.toSorted((a, b) => a.agentId < b.agentId ? -1 : 1), [
			{ ...row, agentId: "sess-me", title: "sess-me", status: "idle", state: "active", self: true },
			{ ...row, agentId: peer.id, title: peer.id, status: "running", state: "active", self: false },
		]);

		// Send, with the trail of receipts. The same call repeated is one message.
		const sent = await dsh.send(me, { to: peer.id, content: "question", mode: "steer" }, "call-1");
		assert.match(sent.state, /^(dispatched|accepted)$/);
		assert.deepEqual(await dsh.receipts(me, sent.messageId, "accepted"), [["accepted", peer.id, "steer, native ID"], ROUTED]);
		const repeated = await dsh.send(me, { to: peer.id, content: "question", mode: "steer" }, "call-1");
		assert.deepEqual([repeated.messageId, repeated.state], [sent.messageId, "accepted"]);
		await assert.rejects(dsh.send(me, { to: peer.id, content: "changed" }, "call-1"), { status: 409, message: /bound to a different intent/ });

		// Refused sends name the reason and store nothing.
		await assert.rejects(dsh.send(me, { to: "nobody", content: "lost" }), { status: 409, message: /exactly `nobody`; the message was not stored/ });
		await assert.rejects(dsh.send(me, { to: peer.id, content: "  " }), { status: 400, message: /`message` must not be empty/ });

		// Inbox, reply and the answer's way back.
		const inbox = await dsh.inbox(peer);
		assert.equal(inbox.count, 1);
		const [conversation] = inbox.conversations;
		assert.deepEqual(conversation.messages.map(({ messageId, content, fromAgentId }) => [messageId, content, fromAgentId]), [[sent.messageId, "question", "sess-me"]]);
		assert.deepEqual(conversation.replyWith, { messageId: sent.messageId, conversationId: sent.conversationId, toAgentId: "sess-me" });
		const answer = await dsh.reply(peer, { messageId: sent.messageId, content: "answer" });
		assert.equal(answer.conversationId, sent.conversationId);
		assert.deepEqual(await dsh.receipts(me, answer.messageId, "accepted"), [["accepted", "sess-me", "followup, native ID"], ROUTED]);
		assert.deepEqual(await dsh.receipts(me, sent.messageId, "answered"), [["accepted", peer.id, "steer, native ID"], ["answered", peer.id, "replied"], ROUTED]);
		assert.deepEqual(texts(me), [["followup", "answer"]]);
		assert.deepEqual(texts(peer), [["steer", "question"]]);

		// Read marks are per message and per reader.
		const later = await dsh.send(me, { to: peer.id, content: "later" });
		assert.deepEqual(await dsh.clear(peer, { messageIds: [sent.messageId] }), { marked: 1 });
		assert.deepEqual((await dsh.inbox(peer)).conversations.flatMap(({ messages }) => messages.map(({ messageId }) => messageId)), [later.messageId]);
		assert.deepEqual(await dsh.clear(peer, {}), { marked: 1 });
		assert.equal((await dsh.inbox(peer)).count, 0);
		assert.equal((await dsh.inbox(me)).count, 1);

		assert.deepEqual(dsh.ctx.__warnings, []);
		await dsh.stop();
		assert.throws(() => process.kill(pid, 0), { code: "ESRCH" }, "the Hub outlived the plugin that started it");
		assert.equal(await healthOf(url), undefined);
	} finally {
		delete process.env.OAB_SERVER_BIN;
		await dsh.stop();
	}
});

test("receipts, ownership and dormancy across a Hub that crashes and returns", needsServer, async () => {
	let hub = await startOabServer();
	const me = fakeAgent("sess-me");
	const sleepy = fakeAgent("sess-sleepy");
	const peer = fakeAgent("sess-peer", {
		followup({ id, content: [{ text }] }) {
			if (text.endsWith("throw")) throw new Error("no room");
			if (text.endsWith("cancel")) {
				const splice = { type: "agent/inbox/spliced", data: { target: "next-turn", start: 0 } };
				peer.session.events.push({ ...splice, data: { ...splice.data, inserted: [{ id }] } },
					{ ...splice, data: { ...splice.data, removedCount: 1, outcome: "canceled" } });
			}
			// The Hub dies with the message handed over and the receipt unsent.
			if (text.endsWith("crash")) void hub.close("SIGKILL");
		},
	});
	const dsh = mount(hub.port, [me, peer, sleepy]);
	let rival;
	try {
		await dsh.ready(peer);

		// Every outcome of a delivery is recorded, and none holds up the next one.
		const accepted = ["accepted", "sess-peer", "followup, native ID"];
		for (const [content, state, expected] of [
			["throw", "unknown", [ROUTED, ["unknown", "sess-peer", "delivery_unknown: native delivery rejected: no room"]]],
			["cancel", "failed", [accepted, ROUTED, ["failed", "sess-peer", "delivery_failed_after_accept: canceled in native inbox"]]],
			["plain", "accepted", [accepted, ROUTED]],
		]) {
			const { messageId } = await dsh.send(me, { to: "sess-peer", content });
			assert.deepEqual(await dsh.receipts(me, messageId, state), expected);
		}
		assert.deepEqual(dsh.ctx.__warnings, []);

		// Another DSH process with the same session loaded cannot write as it.
		rival = mount(hub.port, [me]);
		await waitFor(async () => (await healthOf(hub.url)).wsConnections === 2, { label: "second DSH process" });
		await assert.rejects(rival.send(me, { to: "sess-peer", content: "stolen" }), /not registered on this connection/);

		const { messageId } = await dsh.send(me, { to: "sess-peer", content: "crash" }).catch(() => ({}));
		await waitFor(() => peer.calls.length === 4, { label: "the last message before the crash" });
		await hub.close();

		// While the Hub is away, let one session pass the 180-minute limit and
		// another the 7-day one.
		const database = new DatabaseSync(databasePath());
		const crashed = database.prepare("SELECT message_id FROM channel_messages ORDER BY created_at DESC LIMIT 1").get().message_id;
		if (messageId) assert.equal(messageId, crashed);
		const age = database.prepare("UPDATE oab_activity SET last_activity_at = last_activity_at - ? * 3600000 WHERE session_id = ?");
		assert.equal(age.run(4, "sess-sleepy").changes, 1);
		assert.equal(age.run(8 * 24, "sess-me").changes, 1);
		database.close();

		await rival.stop();
		hub = await startOabServer(hub.port);
		await dsh.ready(me);
		// Its own note of the handover may have died with the Hub.
		assert.deepEqual((await dsh.receipts(me, crashed, "accepted")).filter(([state]) => state !== ROUTED[0]), [accepted]);
		assert.equal(peer.calls.length, 4, "the reconnect started a second native turn");

		// A sleeping session is still connected: a send or a reply reaches and wakes it.
		const sendable = async () => Object.fromEntries((await dsh.list(peer, { includeOffline: false }))
			.map(({ agentId, status, sendable }) => [agentId, [status, sendable]]));
		assert.deepEqual(await sendable(), { "sess-me": ["deep_sleep", true], "sess-peer": ["idle", true], "sess-sleepy": ["sleeping", true] });
		const wake = await dsh.send(peer, { to: "sess-sleepy", content: "wake up" });
		await dsh.receipts(peer, wake.messageId, "accepted");
		assert.deepEqual(texts(sleepy), [["followup", "wake up"]]);
		const answer = await dsh.reply(peer, { messageId: crashed, content: "survived" });
		await dsh.receipts(peer, answer.messageId, "accepted");
		assert.deepEqual(texts(me), [["followup", "survived"]]);
		assert.deepEqual(await sendable(), { "sess-me": ["idle", true], "sess-peer": ["idle", true], "sess-sleepy": ["idle", true] });

		// The session is free for the other process once this one lets go. This
		// plugin did not start the Hub, so it leaves it running.
		const heir = mount(hub.port, [me]);
		await dsh.stop();
		try {
			await heir.ready(me);
			assert.deepEqual((await heir.list(me)).map(({ agentId, self }) => [agentId, self]), [["sess-me", true]]);
		} finally {
			await heir.stop();
		}
		assert.ok(await healthOf(hub.url));
	} finally {
		await dsh.stop();
		await rival?.stop();
		await hub.close();
	}
});

test("an auto-started Hub never migrates an older database and says what to do", needsServer, async () => {
	await (await startOabServer()).close();
	const database = new DatabaseSync(databasePath());
	database.exec("ALTER TABLE oab_conversation_controls DROP COLUMN pause_reason; PRAGMA user_version = 5;");
	database.close();
	const backups = () => readdirSync(dirname(databasePath())).filter((name) => /backup|\.v5\./.test(name));
	process.env.OAB_SERVER_BIN = serverBinary;
	const me = fakeAgent("sess-me");
	const port = await freePort();
	const dsh = mount(port, [me], { autoStart: true });
	try {
		await waitFor(() => dsh.ctx.__warnings.length, { label: "the reason", timeout: 9_000 });
		const [warning] = dsh.ctx.__warnings;
		assert.match(warning, /this database uses schema 5 and this Hub \d+; only an explicit `oab up` migrates it/);
		assert.match(warning, new RegExp(`up --profile=${PROFILE} --port ${port} --binary .*oab-server.* --sha256 [0-9a-f]{64}$`));
		await assert.rejects(dsh.list(me), /only an explicit `oab up` migrates it/);
		assert.deepEqual(backups(), []);
		const untouched = new DatabaseSync(databasePath(), { readOnly: true });
		assert.equal(untouched.prepare("PRAGMA user_version").get().user_version, 5);
		untouched.close();
	} finally {
		delete process.env.OAB_SERVER_BIN;
		await dsh.stop();
	}
});
