import "../test-support/isolation.js";
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { createConnection, createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { apply, fakeCtx, openStore, sleep, startRegistry, waitFor } from "../test-support/host-harness.js";

// DSH-R1: the plugin's daemon autostart must be owned and cancellable.
// 1) disposal while a health request is still pending must not spawn afterwards;
// 2) an autostart-owned hub child must be reaped on disposal;
// 3) an external healthy hub must survive disposal.
// All cases use a creator-owned fake HOME / DSH_OPEN_AGENT_BRIDGE_DIR and an
// explicit random port; the real user HOME and the reviewer orphan are untouched.

const WIN = process.platform === "win32";
const originalFetch = globalThis.fetch;

function tempRoot() {
	const root = mkdtempSync(join(tmpdir(), "oab-dsh-r1-"));
	mkdirSync(join(root, "home"), { recursive: true });
	mkdirSync(join(root, "bridge"), { recursive: true });
	return root;
}

function freePort() {
	const { promise, resolve, reject } = Promise.withResolvers();
	const server = createServer();
	server.once("error", reject);
	server.listen(0, "127.0.0.1", () => {
		const { port } = server.address();
		server.close(() => resolve(port));
	});
	return promise;
}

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

function portOwner(port) {
	try {
		if (WIN) {
			// netstat is present everywhere and avoids PowerShell availability quirks.
			const table = execFileSync("netstat", ["-ano"], { encoding: "utf8" });
			const matcher = new RegExp(`[:.]${port}\\s+\\S+\\s+LISTENING\\s+(\\d+)`, "i");
			for (const line of table.split("\n")) {
				const match = matcher.exec(line);
				if (match) return Number(match[1]);
			}
			return null;
		}
		const out = execFileSync("lsof", ["-ti", `tcp:${port}`], { encoding: "utf8" }).trim();
		return out ? Number(out.split("\n")[0]) : null;
	} catch {
		return null;
	}
}

function ownerByCommandLine(port) {
	try {
		if (WIN) {
			const out = execFileSync(
				"powershell",
				[
					"-NoProfile",
					"-Command",
					`Get-CimInstance Win32_Process -Filter "Name='node.exe'" | Where-Object { $_.CommandLine -like '*dsh-bridge.js*--port ${port}*' } | Select-Object -ExpandProperty ProcessId`,
				],
				{ encoding: "utf8" },
			).trim();
			const pid = Number(out.split(/\s+/).find(Boolean));
			return Number.isFinite(pid) && pid > 0 ? pid : null;
		}
		const out = execFileSync("pgrep", ["-f", `dsh-bridge\\.js.*--port ${port}`], { encoding: "utf8" }).trim();
		return out ? Number(out.split("\n")[0]) : null;
	} catch {
		return null;
	}
}

/** Stop only a process that still serves this exact port from dsh/bin/dsh-bridge.js. */
function stopOwnedPortChild(port) {
	const pid = ownerByCommandLine(port) ?? portOwner(port);
	if (!pid) return null;
	try {
		if (WIN) {
			const cmd = execFileSync("powershell", ["-NoProfile", "-Command", `(Get-CimInstance Win32_Process -Filter 'ProcessId=${pid}').CommandLine`], {
				encoding: "utf8",
			});
			if (!cmd.includes("dsh-bridge.js") || !cmd.includes(`--port ${port}`)) return { pid, refused: true };
		}
		process.kill(pid, "SIGTERM");
		return { pid, stopped: true };
	} catch {
		return { pid, stopped: false };
	}
}

function configFor(port, overrides = {}) {
	return {
		registryUrl: `http://127.0.0.1:${port}`,
		identity: "global",
		autoStart: true,
		autoResumeOffline: true,
		...overrides,
	};
}

async function disposePlugin(ctx) {
	for (const effect of ctx.__effects) await (await effect())();
}

async function cleanupRoot(root, port) {
	if (port !== undefined) {
		stopOwnedPortChild(port);
		try {
			await waitFor(async () => (await listening(port)) === false && ownerByCommandLine(port) === null, {
				timeout: 3_000,
				label: "owned child gone",
			});
		} catch {
			/* red cases may keep the child briefly; the next poll/kill attempt is bounded */
		}
		stopOwnedPortChild(port);
	}
	try {
		rmSync(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
	} catch {
		/* Windows may still hold the DB briefly; the temp root is creator-owned */
	}
}

function isolateEnv(root) {
	const saved = {};
	for (const key of ["HOME", "USERPROFILE", "DSH_HOME", "DSH_OPEN_AGENT_BRIDGE_DIR"]) saved[key] = process.env[key];
	process.env.HOME = join(root, "home");
	process.env.USERPROFILE = join(root, "home");
	process.env.DSH_HOME = join(root, "dsh-home");
	process.env.DSH_OPEN_AGENT_BRIDGE_DIR = join(root, "bridge");
	return () => {
		for (const [key, value] of Object.entries(saved)) {
			if (value === undefined) delete process.env[key];
			else process.env[key] = value;
		}
	};
}

test("disposal during a pending health request cannot spawn a daemon", async () => {
	const root = tempRoot();
	const restoreEnv = isolateEnv(root);
	const port = await freePort();
	const gate = Promise.withResolvers();
	const seenHealth = Promise.withResolvers();
	globalThis.fetch = (input, init) => {
		const url = String(input);
		if (url.endsWith("/health")) {
			seenHealth.resolve(true);
			return gate.promise;
		}
		return originalFetch(input, init);
	};
	const ctx = fakeCtx([], configFor(port), { settings: true });
	let owner = null;
	try {
		apply(ctx);
		await seenHealth.promise;
		await disposePlugin(ctx);

		// The health probe completes only after disposal; it must not spawn.
		gate.resolve(new Response("{}", { status: 503 }));
		let spawned = false;
		for (let i = 0; i < 20 && !spawned; i++) {
			await sleep(100);
			spawned = (await listening(port)) || ownerByCommandLine(port) !== null;
			if (spawned) break;
		}
		owner = ownerByCommandLine(port) ?? portOwner(port);
		assert.equal(spawned, false, `daemon spawned after disposal (port ${port}, pid ${owner ?? "?"})`);
	} finally {
		globalThis.fetch = originalFetch;
		await disposePlugin(ctx).catch(() => {});
		await cleanupRoot(root, port);
		restoreEnv();
	}
});

test("an autostart-owned hub child is reaped on disposal", async () => {
	const root = tempRoot();
	const restoreEnv = isolateEnv(root);
	const port = await freePort();
	const ctx = fakeCtx([], configFor(port), { settings: true });
	let owner = null;
	try {
		apply(ctx);
		await waitFor(() => listening(port) || ownerByCommandLine(port) !== null, { label: "autostart hub child", timeout: 15_000 });
		owner = ownerByCommandLine(port) ?? portOwner(port);
		await disposePlugin(ctx);
		await waitFor(async () => (await listening(port)) === false && ownerByCommandLine(port) === null, {
			label: "owned hub reaped on dispose",
			timeout: 5_000,
		});
		assert.equal(await listening(port), false);
		assert.equal(ownerByCommandLine(port), null);
	} finally {
		await disposePlugin(ctx).catch(() => {});
		await cleanupRoot(root, port);
		restoreEnv();
	}
});

test("an external healthy hub survives plugin disposal", async () => {
	const root = tempRoot();
	const restoreEnv = isolateEnv(root);
	const store = openStore({ path: join(root, "bridge", "external.sqlite") });
	const registry = await startRegistry({ store, port: 0 });
	const ctx = fakeCtx([], configFor(registry.port), { settings: true });
	try {
		apply(ctx);
		await waitFor(() => registry.connections.size === 1, { label: "plugin socket", timeout: 5_000 });
		await disposePlugin(ctx);
		const health = await fetch(`${registry.url}/health`);
		assert.equal(health.ok, true, "external hub was stopped by plugin disposal");
		await waitFor(() => registry.connections.size === 0, { label: "plugin socket closed on disposal", timeout: 3_000 });
	} finally {
		await disposePlugin(ctx).catch(() => {});
		await registry.close();
		store.close();
		await cleanupRoot(root);
		restoreEnv();
	}
});

test("autoStart:false never spawns an owned hub and disposes cleanly", async () => {
	const root = tempRoot();
	const restoreEnv = isolateEnv(root);
	const port = await freePort();
	const ctx = fakeCtx([], configFor(port, { autoStart: false }), { settings: true });
	try {
		apply(ctx);
		await sleep(800);
		assert.equal(await listening(port), false, "autoStart:false spawned a hub");
		await disposePlugin(ctx);
	} finally {
		await disposePlugin(ctx).catch(() => {});
		await cleanupRoot(root, port);
		restoreEnv();
	}
});
