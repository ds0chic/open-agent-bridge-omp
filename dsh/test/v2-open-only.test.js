import "../test-support/isolation.js";
import assert from "node:assert/strict";
import test from "node:test";
import { apply, configFor, disposePlugin, fakeAgent, fakeCtx, startRustHub, waitFor } from "../test-support/host-harness.js";

test("DSH V2 never enumerates history or resumes a target lost after hello", async () => {
	// A V2 Hub has no session token, and older ones do not confirm the hello.
	const hub = await startRustHub({ legacy: true, holdWelcome: true });
	const loaded = fakeAgent("already-loaded");
	const ctx = fakeCtx([loaded], configFor(hub, { backend: "v2", autoResumeOffline: true }), { settings: true });
	let historicalLists = 0;
	let historicalReads = 0;
	ctx.get = (key) => key === "sessionQuery" ? {
		listSessions: async () => {
			historicalLists++;
			return [{ header: { id: "unopened-history", cwd: "/synthetic/history" } }];
		},
		readSession: async () => {
			historicalReads++;
			return {};
		},
	} : undefined;
	const deliver = async (messageId) => {
		hub.send({ type: "deliver", sessionId: "already-loaded", message: hub.store({ messageId, content: "sample" }) });
		return waitFor(() => hub.acksFor(messageId)[0], { label: `receipt for ${messageId}` });
	};
	try {
		apply(ctx);
		const hello = await waitFor(() => hub.hellos[0], { label: "V2 hello" });
		assert.deepEqual(hello.sessions, ["already-loaded"]);
		assert.deepEqual(hello.catalog, ["already-loaded"]);
		assert.equal(historicalLists, 0);

		assert.equal((await deliver("live-v2")).state, "displayed_to_client");
		assert.equal(hub.requests.at(-1).headers["x-oab-session-token"], undefined);
		assert.deepEqual(loaded.calls.map(([kind]) => kind), ["followup"]);

		// The host closes a previously advertised target before its already
		// in-flight delivery arrives at the plugin.
		ctx.__live.delete("already-loaded");
		const ack = await deliver("stale-v2");
		assert.equal(ack.state, "failed");
		assert.match(ack.detail, /^delivery_failed_pre_native:.*no longer loaded/);
		assert.equal(historicalReads, 0);
		assert.deepEqual(ctx.__resumes, []);
		assert.equal(loaded.calls.length, 1, "only the live V2 delivery started native work");
	} finally {
		await disposePlugin(ctx);
		await hub.close();
	}
});
