import "../test-support/isolation.js";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createServer as createHttpServer } from "node:http";
import { createConnection } from "node:net";
import { registerHooks } from "node:module";
import { fileURLToPath } from "node:url";
import test from "node:test";

// DSH-R1: the plugin's Hub autostart must be owned and cancellable.
// 1) disposal while a health request is still pending must not spawn afterwards;
// 2) an autostart-owned hub child must be reaped on disposal;
// 3) an external healthy hub must survive disposal.
// The plugin's `spawn` is redirected to a real child process that stands in for
// `oab-server`, on every platform; its command line is recorded and used.

const HUB_PROCESS = fileURLToPath(new URL("../test-support/rust-hub-process.mjs", import.meta.url));
const spawned = [];
globalThis.__oabTestSpawn = (command, args, options) => {
	const child = spawn(process.execPath, [HUB_PROCESS, ...args], options);
	spawned.push({ command, args, child });
	return child;
};
const hooks = registerHooks({
	resolve(name, context, next) {
		if (name !== "node:child_process" || !context.parentURL?.endsWith("/lib/plugin.js")) return next(name, context);
		return { shortCircuit: true, url: "data:text/javascript,export const spawn = (...args) => globalThis.__oabTestSpawn(...args);" };
	},
});
const { apply, configFor, disposePlugin, fakeAgent, fakeCtx, freePort, sleep, startRustHub, waitFor } = await import("../test-support/host-harness.js");
hooks.deregister();

test.beforeEach(() => { spawned.length = 0; });
test.afterEach(() => { for (const { child } of spawned) child.kill("SIGKILL"); });

function listening(port) {
	const { promise, resolve } = Promise.withResolvers();
	const socket = createConnection({ host: "127.0.0.1", port });
	socket.once("connect", () => {
		socket.destroy();
		resolve(true);
	});
	socket.once("error", () => resolve(false));
	return promise;
}

const mount = (port, overrides) => {
	const ctx = fakeCtx([fakeAgent("sess-daemon"), fakeAgent("sess-peer")], configFor({ url: `http://127.0.0.1:${port}` }, { autoStart: true, ...overrides }), { settings: true });
	apply(ctx);
	return ctx;
};

test("disposal during a pending health request cannot spawn a daemon", async () => {
	const health = Promise.withResolvers();
	const server = createHttpServer((_req, res) => health.resolve(res));
	await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
	const ctx = mount(server.address().port);
	try {
		const response = await health.promise;
		await disposePlugin(ctx);
		// The probe ends only after disposal; it must not lead to a spawn.
		response.destroy();
		await sleep(500);
		assert.equal(spawned.length, 0, "daemon spawned after disposal");
	} finally {
		await disposePlugin(ctx);
		await new Promise((resolve) => server.close(resolve));
	}
});

test("an autostart-owned hub child is reaped on disposal", async () => {
	const port = await freePort();
	process.env.OAB_SERVER_BIN = "/configured/oab-server";
	const ctx = mount(port, { profile: "dev" });
	try {
		await waitFor(() => spawned.length === 1, { label: "autostart hub child" });
		const [{ command, args, child }] = spawned;
		assert.equal(command, "/configured/oab-server");
		assert.deepEqual(args, ["--headless", "--profile", "dev", "--host", "127.0.0.1", "--port", String(port)]);
		// The started Hub is really used, not only running.
		const send = ctx.__tools.find((tool) => tool.name === "bridge_send_agent_message");
		const exec = { agent: ctx.agents.get("sess-daemon") };
		let sent;
		for (let attempt = 0; attempt < 100 && !sent; attempt++) {
			sent = await send.execute({ to: "sess-peer", content: "through the started hub" }, exec).catch(() => sleep(50));
		}
		assert.equal(ctx.agents.get("sess-peer").calls.length, 1);

		await disposePlugin(ctx);
		assert.ok(child.exitCode !== null || child.signalCode !== null, "owned hub still running after disposal");
		assert.equal(await listening(port), false);
		assert.equal(spawned.length, 1);
	} finally {
		delete process.env.OAB_SERVER_BIN;
		await disposePlugin(ctx);
	}
});

test("an external healthy hub survives plugin disposal", async () => {
	const hub = await startRustHub();
	const ctx = mount(hub.port);
	try {
		await waitFor(hub.ready, { label: "plugin handshake", timeout: 5_000 });
		await disposePlugin(ctx);
		await waitFor(() => hub.connections.size === 0, { label: "plugin socket closed on disposal", timeout: 3_000 });
		assert.equal((await fetch(`${hub.url}/health`)).ok, true, "external hub was stopped by plugin disposal");
		assert.equal(spawned.length, 0);
	} finally {
		await disposePlugin(ctx);
		await hub.close();
	}
});

test("autoStart:false never spawns an owned hub and disposes cleanly", async () => {
	const ctx = mount(await freePort(), { autoStart: false });
	try {
		await sleep(800);
		assert.equal(spawned.length, 0, "autoStart:false spawned a hub");
	} finally {
		await disposePlugin(ctx);
	}
});

test("a Hub that cannot start is explained at once, and only once", async () => {
	const start = globalThis.__oabTestSpawn;
	let command = [process.execPath, ["-e", "console.error('Error: ' + process.env.RUST_LOG + ' migrate me first ' + 'x'.repeat(9000)); process.exit(1)"]];
	globalThis.__oabTestSpawn = (_command, args, options) => {
		const child = spawn(...command, options);
		spawned.push({ args, child });
		return child;
	};
	const port = await freePort();
	const ctx = mount(port);
	let hub;
	try {
		// Three attempts, the waits between them included, take less than one full wait for a Hub.
		await waitFor(() => spawned.length === 3, { label: "retries", timeout: 9_000 });
		assert.equal(ctx.__warnings.length, 1);
		assert.match(ctx.__warnings[0], /daemon unavailable: the bridge daemon did not start: Error: off migrate me first x+$/);
		assert.ok(ctx.__warnings[0].length < 2_200);
		const list = () => ctx.__tools.find((tool) => tool.name === "bridge_list_agents").execute({}, { agent: ctx.agents.get("sess-daemon") });
		await assert.rejects(list(), /migrate me first/);

		command = ["/no/such/oab-server", []];
		await assert.rejects(list(), /did not start: spawn .*ENOENT/);

		// Once a person has started the Hub, the plugin finds it.
		hub = await startRustHub({ port });
		await waitFor(hub.ready, { label: "plugin handshake", timeout: 20_000 });
	} finally {
		globalThis.__oabTestSpawn = start;
		await disposePlugin(ctx);
		await hub?.close();
	}
});
