import "../test-support/isolation.js";
import assert from "node:assert/strict";
import test from "node:test";
import { apply, fakeCtx, fakeAgent, openStore, sleep, startRegistry, waitFor } from "../test-support/host-harness.js";

// F: the real host settings seam. `installSettingsSection` hands the plugin a
// getter (not a value); if the plugin stores the getter itself, every
// `config.registryUrl` read is undefined and the plugin never connects even
// though the hub is healthy. This mounts the plugin the way DSH does (a context
// with `inject`) against a private real hub.

test("adopts the DSH settings source and connects to the hub", async () => {
	const store = openStore({ path: ":memory:" });
	const registry = await startRegistry({ store, port: 0 });
	// The fake context exposes `inject` only when asked, as the real host does.
	const ctx = fakeCtx(
		[fakeAgent("sess-config")],
		{ registryUrl: registry.url, identity: "global", autoStart: false, autoResumeOffline: true },
		{ settings: true },
	);
	apply(ctx);
	try {
		await waitFor(() => registry.connections.size === 1, { label: "plugin connects through the settings source", timeout: 3_000 });
		assert.equal(registry.connections.size, 1);
		assert.equal(
			ctx.__warnings.some((line) => /reading 'replace'|daemon unavailable/.test(line)),
			false,
			`unexpected warning: ${ctx.__warnings.join(" | ")}`,
		);
	} finally {
		for (const effect of ctx.__effects) await (await effect())();
		await sleep(100);
		await registry.close();
		store.close();
	}
});

test("autoResumeOffline:false does not resume an unloaded session", async () => {
	const store = openStore({ path: ":memory:" });
	const registry = await startRegistry({ store, port: 0 });
	const ctx = fakeCtx(
		[],
		{ registryUrl: registry.url, identity: "global", autoStart: false, autoResumeOffline: false },
		{ settings: true },
	);
	apply(ctx);
	try {
		// Wait for the hello, not just the socket: a hello processed later replaces
		// the catalog with the plugin's empty one and the message never routes.
		await waitFor(() => registry.connections.values().next().value?.helloSent === true, { label: "plugin hello", timeout: 3_000 });
		const connection = registry.connections.values().next().value;
		connection.catalog.add("sess-cold");
		const created = await fetch(`${registry.url}/channel/messages`, {
			method: "POST",
			headers: { "content-type": "application/json" },
			body: JSON.stringify({ fromAgentId: "mcp-sender", toAgentId: "sess-cold", content: "do not wake", identity: "global" }),
		}).then((response) => response.json());
		registry.deliverPending();
		await waitFor(() => store.getMessage(created.message.messageId).state === "failed", { label: "failed receipt", timeout: 3_000 });
		assert.equal(ctx.__resumes.length, 0, "the plugin resumed a session while autoResumeOffline was false");
	} finally {
		for (const effect of ctx.__effects) await (await effect())();
		await sleep(100);
		await registry.close();
		store.close();
	}
});
