import "../test-support/isolation.js";
import assert from "node:assert/strict";
import test from "node:test";
import { apply, configFor, disposePlugin, fakeAgent, fakeCtx, sleep, startRustHub, waitFor } from "../test-support/host-harness.js";

// F: the real host settings seam. `installSettingsSection` hands the plugin a
// getter (not a value); if the plugin stores the getter itself, every
// `config.registryUrl` read is undefined and the plugin never connects even
// though the hub is healthy. This mounts the plugin the way DSH does (a context
// with `inject`) against a private hub.

test("adopts the DSH settings source and connects to the hub", async () => {
	const hub = await startRustHub();
	// Settings stored by an earlier version keep working: `v2` was the default
	// backend and `autoResumeOffline` never applied to it.
	const ctx = fakeCtx([fakeAgent("sess-config")], configFor(hub, { backend: "v2", autoResumeOffline: true }), { settings: true });
	apply(ctx);
	try {
		await waitFor(hub.ready, { label: "plugin connects through the settings source", timeout: 3_000 });
		assert.deepEqual(ctx.__warnings, []);
	} finally {
		await disposePlugin(ctx);
		await hub.close();
	}
});

test("a profile that still selects the removed standalone backend gets an error, not another Hub", async () => {
	const hub = await startRustHub();
	const agent = fakeAgent("sess-old");
	const ctx = fakeCtx([agent], configFor(hub, { backend: "standalone", autoStart: true }), { settings: true });
	apply(ctx);
	try {
		await waitFor(() => ctx.__warnings.length > 0, { label: "startup warning" });
		assert.match(ctx.__warnings[0], /backend "standalone" was removed/);
		const list = ctx.__tools.find((tool) => tool.name === "bridge_list_agents");
		await assert.rejects(list.execute({}, { agent }), /backend "standalone" was removed.*DSH_BRIDGE_BACKEND/);
		await sleep(1_500); // past the first recovery delay
		assert.equal(ctx.__warnings.length, 1, "the plugin retried a configuration error");
		assert.equal(hub.hellos.length, 0);

		ctx.__configure(configFor(hub));
		await waitFor(hub.ready, { label: "connection after the setting is removed" });

		ctx.__configure(configFor(hub, { backend: "standalone" }));
		await waitFor(() => hub.connections.size === 0, { label: "disconnect when the setting returns" });
	} finally {
		await disposePlugin(ctx);
		await hub.close();
	}
});

test("DSH_BRIDGE_BACKEND=standalone is refused the same way", async () => {
	const hub = await startRustHub();
	process.env.DSH_BRIDGE_BACKEND = "standalone";
	const ctx = fakeCtx([], configFor(hub), { settings: true });
	try {
		apply(ctx);
		await waitFor(() => ctx.__warnings.length > 0, { label: "startup warning" });
		assert.match(ctx.__warnings[0], /backend "standalone" was removed/);
		assert.equal(hub.hellos.length, 0);
	} finally {
		delete process.env.DSH_BRIDGE_BACKEND;
		await disposePlugin(ctx);
		await hub.close();
	}
});
