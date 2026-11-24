import { mkdtempSync, rmSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { WebSocket } from "ws";
import { openStore } from "../lib/core/store.js";
import { startRegistry } from "../lib/core/registry.js";

export { delay };

const QUIET_LOGGER = { error() {}, warn() {}, log() {}, info() {} };

/** Owned temporary root; the caller registers one cleanup hook after the hub. */
export function tempRoot(prefix = "dsh-hub-") {
	const dir = mkdtempSync(join(tmpdir(), prefix));
	return { dir, dbPath: join(dir, "bridge.sqlite") };
}

/** Close the (possibly replaced) hub before removing its DB directory. */
export function disposeHub(t, getHub, dir) {
	t.after(async () => {
		await getHub()?.close();
		rmSync(dir, { recursive: true, force: true, maxRetries: 5, retryDelay: 50 });
	});
}

/** Reserve an unused loopback port for an adapter's configured hub URL. */
export function reserveTcpPort() {
	const server = createServer();
	return new Promise((resolve, reject) => {
		server.once("error", reject);
		server.listen(0, "127.0.0.1", () => {
			const address = server.address();
			const port = typeof address === "object" && address ? address.port : 0;
			server.close(() => {
				if (port > 0) resolve(port);
				else reject(new Error("no TCP port assigned"));
			});
		});
	});
}

/** In-process hub on an OS-assigned (or reserved) port; never the production 7517. */
export async function startHub(dbPath, port = 0) {
	const store = openStore({ path: dbPath });
	const registry = await startRegistry({ store, port, logger: QUIET_LOGGER });
	let closed = false;
	return {
		store,
		registry,
		url: registry.url,
		async close() {
			if (closed) return;
			closed = true;
			await registry.close().catch(() => {});
			store.close();
		},
	};
}

export async function connectSession(url, hello) {
	const ws = new WebSocket(`${url.replace(/^http/, "ws")}/ws`);
	const frames = [];
	ws.on("message", (raw) => {
		frames.push(JSON.parse(String(raw)));
	});
	await new Promise((resolve, reject) => {
		ws.once("open", () => {
			ws.send(
				JSON.stringify({
					type: "hello",
					pid: process.pid,
					identity: "global",
					sessions: [],
					catalog: [],
					...hello,
				}),
			);
			resolve();
		});
		ws.once("error", reject);
	});
	await waitFor(() => frames.some((frame) => frame.type === "welcome"), {
		label: "welcome",
	});
	let closed = false;
	return {
		ws,
		frames,
		send(frame) {
			ws.send(JSON.stringify(frame));
		},
		async close() {
			if (closed) return;
			closed = true;
			if (ws.readyState !== WebSocket.OPEN) {
				ws.terminate();
				return;
			}
			await new Promise((resolve) => {
				ws.once("close", resolve);
				ws.close();
			});
		},
	};
}

export function waitFor(predicate, { timeout = 3_000, interval = 20, label = "condition" } = {}) {
	return new Promise((resolve, reject) => {
		const deadline = Date.now() + timeout;
		const tick = async () => {
			try {
				const value = await predicate();
				if (value) {
					resolve(value);
					return;
				}
			} catch (error) {
				reject(error);
				return;
			}
			if (Date.now() >= deadline) {
				reject(new Error(`timeout waiting for ${label}`));
				return;
			}
			setTimeout(() => void tick(), interval);
		};
		void tick();
	});
}

export async function post(url, path, body) {
	const response = await fetch(`${url}${path}`, {
		method: "POST",
		headers: { "content-type": "application/json" },
		body: JSON.stringify(body),
	});
	return { status: response.status, body: await response.json() };
}

export async function get(url, path) {
	const response = await fetch(`${url}${path}`);
	return { status: response.status, body: await response.json() };
}

export function deliverFrames(frames, messageId) {
	return frames.filter(
		(frame) => frame.type === "deliver" && frame.message?.messageId === messageId,
	);
}
