// Shared host-side test harness for the DSH bridge plugin. Test-support only:
// not discovered by `node --test` and not imported by production code.
//
// The "host" boundary is the plugin context (`ctx`) and the native agent
// methods (`followup`/`steer`/`inject`); routes, WebSocket frames, SQLite and
// ACKs are the real production code.

import { apply } from "../lib/plugin.js";
import { startRegistry } from "../lib/core/registry.js";
import { openStore } from "../lib/core/store.js";

export function waitFor(predicate, { timeout = 4_000, interval = 20, label = "condition" } = {}) {
	return new Promise((resolve, reject) => {
		const deadline = Date.now() + timeout;
		const tick = () => {
			const value = predicate();
			if (value) return resolve(value);
			if (Date.now() > deadline) return reject(new Error(`timed out waiting for ${label}`));
			setTimeout(tick, interval);
		};
		tick();
	});
}

export function sleep(ms) {
	return new Promise((resolve) => setTimeout(resolve, ms));
}

/**
 * A fake native DSH agent. `followup`/`steer`/`inject` may be async: the tests
 * use deferred promises to model host acceptance that resolves or rejects
 * after the bridge has already seen the call.
 */
export function fakeAgent(id, { status = "idle", followup, steer, inject, whenIdle } = {}) {
	const agent = {
		id,
		status,
		inbox: { nextTurn: [], nextStep: [] },
		session: { events: [], header: { id, seedLength: 0 } },
		calls: [],
		followup(message) {
			this.calls.push(["followup", message]);
			return followup?.(message);
		},
		steer(message) {
			this.calls.push(["steer", message]);
			return steer?.(message);
		},
		inject(message) {
			this.calls.push(["inject", message]);
			return inject?.(message);
		},
		whenIdle: whenIdle ?? (async () => {}),
	};
	return agent;
}

/**
 * Fake plugin context. `inject` is implemented so the real settings installer
 * runs and adopts `config`; no production code reads test-only fields.
 */
export function fakeCtx(agents, config, { settings = false } = {}) {
	const tools = [];
	const effects = [];
	const warnings = [];
	const live = new Map(agents.map((agent) => [String(agent.id), agent]));
	const resumes = [];
	const ctx = {
		tools: { register: (tool) => tools.push(tool) },
		agents: {
			list: () => [...live.values()],
			get: (id) => live.get(String(id)),
			resume: async (options) => {
				resumes.push(options);
				const resumed = fakeAgent(options.resumeSessionId, { status: "idle" });
				live.set(String(resumed.id), resumed);
				return { agent: resumed, dispose: async () => {} };
			},
		},
		get: (key) =>
			key === "sessionQuery"
				? {
						readSession: async (id) => ({ session: { header: { id } }, events: [] }),
						listSessions: async () => [],
					}
				: undefined,
		on: () => {},
		effect: (fn) => effects.push(fn),
		logger: {
			warn: (...parts) => warnings.push(parts.map(String).join(" ")),
			info: () => {},
			error: (...parts) => warnings.push(parts.map(String).join(" ")),
		},
		...(settings
			? {
					inject: (_deps, callback) =>
						callback({
							settings: {
								register: (_ns, _schema) => ({
									get: () => config,
									watch: () => {},
								}),
							},
							effect: () => {},
						}),
				}
			: {}),
		__tools: tools,
		__effects: effects,
		__warnings: warnings,
		__resumes: resumes,
		__live: live,
	};
	return ctx;
}

export function hubConnection(registry) {
	return registry.connections.keys().next().value;
}

export function deliverFrame(ws, { sessionId, message }) {
	ws.send(JSON.stringify({ type: "deliver", sessionId, message }));
}

export async function postMessage(url, body) {
	const response = await originalFetch(`${url}/channel/messages`, {
		method: "POST",
		headers: { "content-type": "application/json" },
		body: JSON.stringify(body),
	});
	return response.json();
}

const originalFetch = globalThis.fetch;

/** Replace global fetch for the plugin's ACK calls; `failAcks` toggles outages. */
export function installAckOutage(control) {
	globalThis.fetch = async (input, init) => {
		const url = String(input);
		if (control.failAcks && url.endsWith("/channel/acks")) {
			control.attempts++;
			return new Response(JSON.stringify({ error: "ack endpoint unavailable" }), {
				status: 503,
				headers: { "content-type": "application/json" },
			});
		}
		return originalFetch(input, init);
	};
	return () => {
		globalThis.fetch = originalFetch;
	};
}

/** Start a private registry and mounted plugin; returns everything the test owns. */
export async function startHost({
	agents = [],
	config = {},
	store = openStore({ path: ":memory:" }),
	registry = null,
	settings = false,
} = {}) {
	const hub = registry ?? (await startRegistry({ store, port: 0 }));
	const merged = {
		registryUrl: hub.url,
		identity: "global",
		autoStart: false,
		autoResumeOffline: true,
		...config,
	};
	process.env.DSH_BRIDGE_URL = merged.registryUrl;
	const ctx = fakeCtx(agents, merged, { settings });
	apply(ctx);
	await waitFor(() => hub.connections.size === 1, { label: "plugin socket" });
	return {
		store,
		registry: hub,
		ctx,
		async stop() {
			for (const effect of ctx.__effects) await (await effect())();
			await new Promise((resolve) => setTimeout(resolve, 100));
			await hub.close();
			store.close();
		},
	};
}

/** Start a registry on a fixed port later (startup-recovery scenarios). */
export async function startRegistryOn(port, store = openStore({ path: ":memory:" })) {
	return startRegistry({ store, port });
}

export { apply, openStore, startRegistry };
