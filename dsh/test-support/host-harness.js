// Shared host-side test harness for the DSH bridge plugin. Test-support only:
// not discovered by `node --test` and not imported by production code.
//
// The "host" boundary is the plugin context (`ctx`) and the native agent
// methods (`followup`/`steer`/`inject`). The plugin, its HTTP and its WebSocket
// are the real production code, against the in-memory Hub of `rust-hub.js`.

import { apply } from "../lib/plugin.js";
import { startRustHub } from "./rust-hub.js";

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
 * runs and adopts `config`; `__configure` stores a new section, as a user edit
 * would. No production code reads test-only fields.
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
		fiber: {}, // the settings installer reads its state on every change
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
								// Resolved through the plugin's own schema, like the host.
								register: (_ns, schema) => {
									const watchers = [];
									ctx.__configure = (next) => {
										config = next;
										for (const watcher of watchers) watcher();
									};
									return { get: () => schema(config), watch: (watcher) => watchers.push(watcher) };
								},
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

/** The settings a test profile stores for one Hub; nothing is auto-started. */
export function configFor(hub, overrides = {}) {
	return { registryUrl: hub.url, identity: "global", autoStart: false, ...overrides };
}

export async function disposePlugin(ctx) {
	for (const effect of ctx.__effects) await (await effect())();
}

/** Start a private Hub and mounted plugin; returns everything the test owns. */
export async function startHost({ agents = [], legacy = false } = {}) {
	const hub = await startRustHub({ legacy });
	const ctx = fakeCtx(agents, configFor(hub), { settings: true });
	apply(ctx);
	await waitFor(hub.ready, { label: "plugin handshake" });
	return {
		hub,
		ctx,
		tool: (name) => ctx.__tools.find((entry) => entry.name === name),
		async stop() {
			await disposePlugin(ctx);
			await hub.close();
		},
	};
}

export { apply, startRustHub };
