// open-agent-bridge plugin for DeepSeek Harness.
//
// Host half only: every live Agent session in this process joins the bridge over
// a WebSocket, receives `deliver` frames and turns them into native agent input
// (`followup` / `steer` / `inject`), and reports delivery receipts. Routing,
// persistence and the MCP surface live in the separate `dsh-bridge` daemon, so
// sessions in different DSH processes (and non-DSH MCP clients) share one hub.
//
// Rust Hub (V2) registers and routes only loaded sessions. The separate
// standalone daemon also supports resuming unloaded sessions before delivery.
import { spawn } from "node:child_process";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { createUserMessage, freezeMessage } from "@deepseek-ai/dsh-llm/message";
import { installSettingsSection } from "@deepseek-ai/dsh-settings";
import { defineTool } from "@deepseek-ai/dsh-tools";
import z from "@deepseek-ai/schemastery";
import { deliverToAgent, findNativeDelivery, reconcileReceipt } from "./delivery.js";
import { v2Client } from "./v2.js";
import { Hub, profileOf } from "./hub.js";

export const name = "dsh-open-agent-bridge";
export const inject = ["agents", "tools", "sessionQuery"];

const BIN = resolve(dirname(fileURLToPath(import.meta.url)), "../bin/dsh-bridge.js");
const SETTINGS_NAMESPACE = "open-agent-bridge";
const SETTINGS_SCHEMA = z.object({
	backend: z.union(["v2", "standalone"]).default(process.env.DSH_BRIDGE_BACKEND ?? "v2"),
	registryUrl: z.string().default(""),
	identity: z.string().default(process.env.DSH_BRIDGE_IDENTITY ?? process.env.AGENT_BRIDGE_IDENTITY ?? "global"),
	profile: z.string().default(process.env.OAB_PROFILE ?? "default"),
	autoStart: z.boolean().default(true),
	autoResumeOffline: z.boolean().default(true),
});

const text = (value) => [{ type: "text", text: typeof value === "string" ? value : JSON.stringify(value, null, 2) }];
const jsonOutput = { schema: { type: "json" }, render: (_args, value) => text(value) };

export function apply(ctx) {
	const agents = ctx.agents;
	const hub = new Hub();
	const defaultConfig = {
		backend: process.env.DSH_BRIDGE_BACKEND ?? "v2",
		registryUrl: "",
		identity: process.env.DSH_BRIDGE_IDENTITY ?? process.env.AGENT_BRIDGE_IDENTITY ?? "global",
		profile: process.env.OAB_PROFILE ?? "default",
		autoStart: true,
		autoResumeOffline: true,
	};
	let config = defaultConfig;
	let endpointGeneration = 0;
	let settingsStarted = false;
	// installSettingsSection hands back a getter, not a value: keep it and read
	// the current section whenever the host reports a change.
	let readSettings = () => defaultConfig;
	function adoptSettings() {
		const previous = config;
		config = { ...defaultConfig, ...readSettings() };
		if (!settingsStarted) return; // install-time callbacks run before wiring
		if (stopped()) return;
		const endpointChanged = previous.registryUrl !== config.registryUrl || previous.identity !== config.identity || previous.backend !== config.backend
			|| previous.profile !== config.profile;
		if (endpointChanged) {
			endpointGeneration++;
			clearTimeout(welcomeTimer);
			welcomeTimer = null;
			hub.reset();
			inflight.clear();
			pendingAcks.clear();
			completedAcks.clear();
			knownAccepted.clear();
			for (const abort of reconcilers.values()) abort.abort();
			reconcilers.clear();
			const old = socket;
			socket = null;
			clearTimeout(reconnectTimer);
			reconnectTimer = null;
			try {
				old?.close();
			} catch {
				/* ignore */
			}
			void reapOwnedDaemon();
			recoveryDelay = 1_000;
		}
		void recoverConnection();
		void flushAcks();
	}
	if (typeof ctx.inject === "function") {
		installSettingsSection(ctx, SETTINGS_NAMESPACE, SETTINGS_SCHEMA, defaultConfig, {
			setSource(getSource) {
				readSettings = typeof getSource === "function" ? getSource : () => getSource;
				adoptSettings();
			},
			onChange() {
				adoptSettings();
			},
		});
	}

	const resumed = new Map();
	const reconcilers = new Map();
	const knownAccepted = new Map();
	const inflight = new Map();
	/** Terminal/native receipts waiting for the hub to accept the POST. */
	const pendingAcks = new Map();
	const completedAcks = new Set();
	const shutdownController = new AbortController();
	let socket = null;
	let reconnectTimer = null;
	let catalogTimer = null;
	let welcomeTimer = null;
	let reconnectDelay = 1_000;
	let recoveryTimer = null;
	let recoveryDelay = 1_000;
	let recovering = false;
	let ackTimer = null;
	let ackDelay = 1_000;
	let flushingAcks = false;
	let stopping = false;
	let starting = null;
	/** The hub child this plugin spawned (never an externally managed hub). */
	let ownedDaemon = null;
	let stopPromise = null;

	const stopped = () => stopping || shutdownController.signal.aborted;
	const stoppedError = () => new Error("plugin stopped");

	const sessionQuery = () => ctx.get("sessionQuery");
	const titleOf = (agent) => {
		const service = ctx.get("sessionTitle");
		try {
			return service?.get?.(agent.session)?.title ?? "";
		} catch {
			return "";
		}
	};

	// ── HTTP helpers ──────────────────────────────────────────────────────────

	function base() {
		if (config.backend === "v2" && profileOf(config) !== "default" && !config.registryUrl
			&& !process.env.OAB_BACKEND_URL && !process.env.AGENT_BRIDGE_REGISTRY_URL && !process.env.DSH_BRIDGE_URL) {
			throw new Error("Set registryUrl for a named Hub profile");
		}
		const defaultUrl = config.backend === "standalone"
			? process.env.DSH_BRIDGE_URL || "http://127.0.0.1:7517"
			: process.env.OAB_BACKEND_URL || process.env.AGENT_BRIDGE_REGISTRY_URL || process.env.DSH_BRIDGE_URL || "http://127.0.0.1:4999";
		return (config.registryUrl || defaultUrl).replace(/\/+$/, "");
	}

	function healthSignal() {
		const timeout = AbortSignal.timeout(1_500);
		return typeof AbortSignal.any === "function" ? AbortSignal.any([timeout, shutdownController.signal]) : timeout;
	}

	async function healthy() {
		const generation = endpointGeneration;
		const endpoint = base();
		let response;
		try {
			response = await hub.fetch(endpoint + "/health", config, { signal: healthSignal(), redirect: "error" });
		} catch {
			if (generation !== endpointGeneration) throw new Error("Bridge endpoint changed");
			return false;
		}
		if (!response.ok) throw new Error("Hub unavailable (HTTP " + response.status + ")");
		const health = await response.json();
		if (generation !== endpointGeneration) throw new Error("Bridge endpoint changed");
		const standalone = config.backend === "standalone";
		if (health.product !== (standalone ? "dsh-bridge" : "open-agent-bridge") || health.protocolMajor !== (standalone ? 1 : 2)) {
			throw new Error(`Unexpected ${config.backend} backend at ${base()}`);
		}
		if (!standalone) hub.verify(health.hub, config, endpoint);
		return health.status === "ok";
	}

	/** Stop only the hub child this plugin started; external healthy hubs are
	 *  never touched. Bounded: kill, wait for exit, then force if needed. */
	async function reapOwnedDaemon() {
		const child = ownedDaemon;
		ownedDaemon = null;
		if (!child || child.exitCode !== null || child.signalCode !== null) return;
		let resolveExit;
		const exited = new Promise((resolve) => {
			resolveExit = resolve;
			child.once("exit", resolve);
		});
		const timer = setTimeout(resolveExit, 3_000);
		timer.unref?.();
		try {
			child.kill();
		} catch {
			/* already gone */
		}
		const forced = new Promise((resolve) => {
			const fallback = setTimeout(resolve, 3_000);
			fallback.unref?.();
		});
		await Promise.race([exited, forced]);
		clearTimeout(timer);
		if (child.exitCode === null && child.signalCode === null) {
			try {
				child.kill("SIGKILL");
			} catch {
				/* already gone */
			}
		}
	}

	async function ensureDaemon() {
		if (stopped()) throw stoppedError();
		if (await healthy()) {
			if (stopped()) throw stoppedError();
			return;
		}
		if (stopped()) throw stoppedError();
		// Do not race the one-shot coordinator during a V4 hot switch.
		if (hub.v4) throw new Error("Hub restarting; wait for a new session welcome");
		if (!config.autoStart) throw new Error(`bridge daemon is not reachable at ${base()}`);
		if (!starting) {
			const url = new URL(base());
			if (url.protocol !== "http:" || !["localhost", "127.0.0.1", "[::1]"].includes(url.hostname)) {
				throw new Error(`Remote backend ${base()} is unreachable`);
			}
			const host = url.hostname === "localhost" ? "127.0.0.1" : url.hostname.replace(/^\[|\]$/g, "");
			const port = url.port || "80";
			if (stopped()) throw stoppedError();
			// A settings endpoint change must not strand the previous owned hub.
			await reapOwnedDaemon();
			if (stopped()) throw stoppedError();
			const standalone = config.backend === "standalone";
			const executable = standalone ? process.execPath : (process.env.OAB_SERVER_BIN ?? "oab-server");
			const args = standalone ? [BIN, "serve"] : ["--headless"];
			if (!standalone && profileOf(config) !== "default") args.push("--profile", profileOf(config));
			const child = spawn(executable, [...args, "--host", host, "--port", port], {
				stdio: "ignore",
				env: { ...process.env, DSH_BRIDGE_IDENTITY: config.identity },
			});
			ownedDaemon = child;
			const clearOwned = () => {
				if (ownedDaemon === child) ownedDaemon = null;
			};
			child.once("exit", clearOwned);
			child.once("error", clearOwned);
			starting = (async () => {
				const deadline = Date.now() + 10_000;
				try {
					while (Date.now() < deadline) {
						if (stopped()) throw stoppedError();
						if (await healthy()) {
							if (stopped()) throw stoppedError();
							return;
						}
						await new Promise((r) => setTimeout(r, 200));
					}
					throw new Error(`could not start the bridge daemon at ${base()}`);
				} catch (error) {
					await reapOwnedDaemon();
					throw error;
				}
			})().finally(() => {
				starting = null;
			});
		}
		await starting;
		if (stopped()) throw stoppedError();
	}

	function callSignal() {
		const timeout = AbortSignal.timeout(15_000);
		return typeof AbortSignal.any === "function" ? AbortSignal.any([timeout, shutdownController.signal]) : timeout;
	}

	async function call(path, init = {}, actorId) {
		const generation = endpointGeneration;
		if (socket?.readyState !== 1) await ensureDaemon();
		if (stopped()) throw stoppedError();
		if (generation !== endpointGeneration) throw new Error("Bridge endpoint changed during the request");
		const response = await hub.fetch(base() + path, config, {
			...init,
			headers: { "content-type": "application/json", ...init.headers, ...hub.headers(socket, actorId, agents) },
			redirect: "error",
			signal: callSignal(),
		});
		if (!response.ok) {
			const error = await response.text();
			throw Object.assign(new Error("Bridge returned " + response.status + ": " + error), { status: response.status });
		}
		if (hub.v4 && path === "/channel/ack" && response.status !== 200) throw new Error("ACK was not confirmed");
		const value = await response.json();
		if (generation !== endpointGeneration) throw new Error("Bridge endpoint changed during the request");
		return value;
	}

	/** Queue one receipt and try to land it; the queue coalesces by message+state
	 *  and survives hub outages until it is acknowledged or the plugin stops. */
	function queueAck(message, state, detail, actorId) {
		const { conversationId, messageId, attemptCount = 1 } = message;
		if (stopping || !messageId) return;
		if (config.backend === "v2") {
			if (state === "discarded") {
				state = "failed";
				if (hub.v4) detail = "delivery_failed_after_accept: canceled in native inbox";
			} else if (state !== "accepted" && state !== "failed" && state !== "unknown") return;
		}
		const key = JSON.stringify([conversationId, messageId, actorId, attemptCount, state]);
		// Retry the original proof verbatim, including its native detail.
		if (completedAcks.has(key) || pendingAcks.has(key)) return;
		pendingAcks.set(key, { conversationId, messageId, state, detail, actorId, attemptCount });
		void flushAcks();
	}

	/** A receipt that already exists at the hub must not be appended again
	 *  (queued flush after reconnect/restart may replay an already-landed ACK). */
	async function ackAlreadyRecorded(ack) {
		try {
			const body = await call(`/channel/messages/${encodeURIComponent(ack.messageId)}/receipts`);
			return (body?.receipts ?? []).some((receipt) => receipt.state === ack.state && receipt.actorId === ack.actorId);
		} catch {
			return false;
		}
	}

	function scheduleAckFlush() {
		if (stopping || ackTimer || pendingAcks.size === 0) return;
		if (hub.v4 && ![...pendingAcks.values()].some((ack) => hub.owns(socket, ack.actorId, agents))) return;
		ackTimer = setTimeout(() => {
			ackTimer = null;
			void flushAcks();
		}, ackDelay);
		ackTimer.unref?.();
		ackDelay = Math.min(ackDelay * 2, 30_000);
	}

	// Permanent conflicts are not confirmations. They do, however, end the
	// retry for this exact actor, attempt and fact, including duplicate frames.
	function finishAck(key) {
		pendingAcks.delete(key);
		completedAcks.add(key);
		if (completedAcks.size > 2_000) completedAcks.delete(completedAcks.values().next().value);
	}

	async function flushAcks() {
		if (stopping || flushingAcks || pendingAcks.size === 0) return;
		if (ackTimer) {
			clearTimeout(ackTimer);
			ackTimer = null;
		}
		flushingAcks = true;
		try {
			for (const [key, ack] of [...pendingAcks]) {
				if (stopping) return;
				if (config.backend === "standalone" && await ackAlreadyRecorded(ack)) {
					if (pendingAcks.get(key) !== ack) continue;
					finishAck(key);
					continue;
				}
				if (pendingAcks.get(key) !== ack) continue;
				// A reopened socket is not an authenticated owner until welcome.
				// An unloaded session must not block receipts for other sessions.
				if (hub.v4 && !hub.owns(socket, ack.actorId, agents)) continue;
				try {
					const state = config.backend === "v2" && !hub.v4 && ack.state === "accepted"
						? "displayed_to_client" : ack.state;
					const saved = await call(config.backend === "standalone" ? "/channel/acks" : "/channel/ack", {
						method: "POST",
						body: JSON.stringify({
							...(hub.v4 ? { identity: config.identity, conversationId: ack.conversationId } : {}),
							messageId: ack.messageId,
							state,
							actorId: ack.actorId,
							actorType: "client",
							attemptCount: ack.attemptCount,
							detail: ack.detail,
						}),
					}, ack.actorId);
					if (pendingAcks.get(key) !== ack) continue;
					if (hub.v4 && (saved?.messageId !== ack.messageId || saved.conversationId !== ack.conversationId
						|| saved.attemptCount !== ack.attemptCount || saved.actorId !== ack.actorId || saved.actorType !== "client"
						|| saved.state !== (state === "unknown" ? "failed" : state)
						|| saved.detail !== (state === "unknown" ? "delivery_unknown: " + ack.detail : ack.detail))) {
						throw new Error("Hub returned a different receipt");
					}
					finishAck(key);
					ackDelay = 1_000;
				} catch (error) {
					if (stopping) return;
					if (pendingAcks.get(key) !== ack) continue;
					if (hub.v4 && [400, 409, 422].includes(error.status)) {
						finishAck(key);
						ctx.logger?.warn?.("[open-agent-bridge] receipt rejected for " + ack.messageId + ": HTTP " + error.status);
						continue;
					}
					ctx.logger?.warn?.(
						`[open-agent-bridge] ack ${ack.state} for ${ack.messageId} failed (queued): ${String(error?.message ?? error)}`,
					);
					scheduleAckFlush();
					return;
				}
			}
		} finally {
			flushingAcks = false;
			if (hub.v4) scheduleAckFlush();
			else if (!stopping && pendingAcks.size > 0 && !ackTimer) void flushAcks();
		}
	}

	// ── Agent resolution (live or resumed) ────────────────────────────────────

	async function resumeAgent(id) {
		const existing = agents.get(id);
		if (existing) return existing;
		let pending = resumed.get(id);
		if (!pending) {
			pending = (async () => {
				const query = sessionQuery();
				if (!query) throw new Error("this deployment has no sessionQuery; cannot resume an offline session");
				const inspected = await query.readSession(id).catch((error) => {
					if (error?.code === "SESSION_QUERY_SESSION_NOT_FOUND") return undefined;
					throw error;
				});
				if (!inspected) throw new Error(`session ${id} does not exist in this process`);
				let presetId = inspected.session.agentPreset;
				const events = inspected.events ?? [];
				for (let i = events.length - 1; i >= 0; i--) {
					const event = events[i];
					if (event?.type === "agent-preset/selected") {
						presetId = event.data.agentPreset;
						break;
					}
				}
				const presets = ctx.get("agentPresets");
				const defaultModel = ctx.get("agentDefaultModel");
				const selection = defaultModel?.currentSelection?.() ?? { provider: "", model: "" };
				const handle = await agents.resume({
					resumeSessionId: id,
					agentOptions: { provider: selection.provider ?? "", model: selection.model ?? "" },
					...(presets && presetId !== undefined
						? {
								setup: async (agentCtx) => {
									await presets.mount(agentCtx, presetId);
								},
							}
						: {}),
				});
				return handle;
			})();
			resumed.set(id, pending);
			pending.catch(() => resumed.delete(id));
		}
		const handle = await pending;
		return handle.agent ?? handle;
	}

	// ── Delivery ──────────────────────────────────────────────────────────────

	const createMessage = ({ text: body, source }) => {
		const identified = createUserMessage({ content: [{ type: "text", text: body }], source });
		return freezeMessage(identified);
	};

	function startReconcile(agent, messageId, nativeMessageId, acknowledge) {
		if (stopping || reconcilers.has(messageId)) return;
		const abort = new AbortController();
		reconcilers.set(messageId, abort);
		reconcileReceipt({
			agent,
			messageId: nativeMessageId ?? messageId,
			onState: (state) => acknowledge(state, "inbox transition observed"),
			signal: abort.signal,
		})
			.catch((error) => {
				ctx.logger?.warn?.(
					`[open-agent-bridge] receipt reconciliation failed for ${messageId}: ${String(error?.message ?? error)}`,
				);
			})
			.finally(() => {
				if (reconcilers.get(messageId) === abort) reconcilers.delete(messageId);
				const entry = knownAccepted.get(messageId);
				if (entry) entry.agent = null;
			});
	}

	async function deliver(frame) {
		const message = frame.message;
		const sessionId = String(frame.sessionId ?? message?.toAgentId ?? "");
		if (stopping || !message || !sessionId || !message.messageId) return;
		if (hub.v4 && (!hub.owns(socket, sessionId, agents) || message.identity !== config.identity
			|| (message.toAgentId && message.toAgentId !== sessionId)
			|| !message.conversationId || !Number.isSafeInteger(message.attemptCount) || message.attemptCount < 1)) return;

		const key = JSON.stringify([sessionId, message.messageId]);
		const pending = inflight.get(key);
		if (pending) {
			// A concurrent duplicate frame shares this attempt; the first one ACKs.
			await pending.catch(() => {});
			return;
		}
		const task = runDelivery(message, sessionId, key);
		inflight.set(key, task);
		try {
			await task;
		} catch (error) {
			ctx.logger?.warn?.(
				`[open-agent-bridge] delivery ${message.messageId} failed: ${String(error?.message ?? error)}`,
			);
		} finally {
			if (inflight.get(key) === task) inflight.delete(key);
		}
	}

	async function runDelivery(message, sessionId, key) {
		const messageId = message.messageId;
		const generation = endpointGeneration;
		const acknowledge = (state, detail) => {
			if (generation === endpointGeneration) queueAck(message, state, detail, sessionId);
		};
		const known = knownAccepted.get(key);
		if (known) {
			if (known.uncertain) {
				acknowledge("unknown", known.detail);
				return;
			}
			// ACK loss/replay: the native turn already exists for this message.
			acknowledge("accepted", known.detail);
			if (known.agent) startReconcile(known.agent, key, known.nativeMessageId ?? messageId, acknowledge);
			return;
		}

		let agent;
		try {
			agent = agents.get(sessionId);
			if (!agent) {
				if (config.backend !== "standalone") {
					acknowledge("failed", "delivery_failed_pre_native: target is no longer loaded");
					return;
				}
				if (!config.autoResumeOffline) {
					acknowledge("failed", "delivery_failed_pre_native: target is offline and autoResumeOffline is disabled");
					return;
				}
				agent = await resumeAgent(sessionId);
			}
		} catch (error) {
			acknowledge("failed", `delivery_failed_pre_native: could not resolve session: ${String(error?.message ?? error)}`);
			return;
		}
		if (stopping || generation !== endpointGeneration) return;

		const remember = (record) => {
			if (knownAccepted.size >= 2_000) knownAccepted.delete(knownAccepted.keys().next().value);
			knownAccepted.set(key, record);
		};
		const rejected = (error) => {
			if (generation !== endpointGeneration || stopping) return;
			const detail = "native delivery rejected: " + String(error?.message ?? error);
			if (hub.v4) remember({ uncertain: true, detail });
			acknowledge(hub.v4 ? "unknown" : "failed", detail);
		};
		let result;
		try {
			result = deliverToAgent(agent, message, { createMessage });
		} catch (error) {
			rejected(error);
			return;
		}

		if (result.acceptance) {
			try {
				await result.acceptance;
			} catch (error) {
				rejected(error);
				return;
			}
			if (stopping || generation !== endpointGeneration) return;
		}

		let nativeMessageId;
		try {
			nativeMessageId = findNativeDelivery(agent, messageId)?.id ?? result.nativeMessageId;
		} catch (error) {
			rejected(error);
			return;
		}
		const modeDetail = `${result.mode}${result.downgradedFrom ? ` (downgraded from ${result.downgradedFrom}: target not running)` : ""}`;
		const detail = `${result.alreadyAccepted ? "already accepted" : modeDetail}${nativeMessageId ? `, native ${nativeMessageId}` : ""}`;
		remember({ nativeMessageId, agent, detail });
		acknowledge("accepted", detail);
		startReconcile(agent, key, nativeMessageId ?? messageId, acknowledge);
	}

	// ── Catalog + socket ──────────────────────────────────────────────────────

	async function catalog() {
		const live = agents.list().map((agent) => String(agent.id));
		const sessions = new Map();
		for (const id of live) sessions.set(id, { sessionId: id, title: titleOf(agents.get(id)) });
		const query = config.backend === "standalone" ? sessionQuery() : undefined;
		if (query?.listSessions) {
			try {
				for (const record of await query.listSessions()) {
					const id = String(record.header?.id ?? "");
					if (!id || sessions.has(id)) continue;
					if (record.header?.origin === "subagent") continue;
					sessions.set(id, { sessionId: id, title: "", cwd: record.header?.cwd ?? "" });
				}
			} catch {
				/* the live set is still a valid catalog */
			}
		}
		return [...sessions.values()];
	}

	async function sendHello() {
		const ws = socket;
		if (ws?.readyState !== 1) return;
		const entries = await catalog();
		if (ws !== socket || ws.readyState !== 1) return;
		const sessions = entries.filter((e) => agents.get(e.sessionId)).map((e) => e.sessionId);
		if (config.backend === "v2" && !hub.offer(ws, sessions, agents)) return;
		if (hub.v4 && !welcomeTimer) {
			welcomeTimer = setTimeout(() => {
				welcomeTimer = null;
				if (socket === ws) ws.close();
			}, 5_000);
			welcomeTimer.unref?.();
		}
		ws.send(
			JSON.stringify({
				type: "hello",
				pid: process.pid,
				host: "127.0.0.1",
				identity: config.identity,
				processName: `dsh-${process.pid}`,
				sessions,
				catalog: entries.map((e) => e.sessionId),
				names: Object.fromEntries(entries.filter((e) => e.title).map((e) => [e.sessionId, e.title])),
				projects: Object.fromEntries(entries.map((e) => [e.sessionId, e.cwd ?? ""])),
			}),
		);
	}

	function scheduleCatalogSync() {
		if (catalogTimer) return;
		catalogTimer = setTimeout(() => {
			catalogTimer = null;
			void sendHello();
		}, 100);
		catalogTimer.unref?.();
	}

	function connect() {
		if (stopping) return;
		if (socket && (socket.readyState === 0 || socket.readyState === 1)) return;
		const url = new URL(base());
		url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
		url.pathname = "/ws";
		let ws;
		try {
			ws = hub.connect(url, config);
		} catch (error) {
			ctx.logger?.warn?.(`[open-agent-bridge] socket open failed: ${String(error?.message ?? error)}`);
			scheduleReconnect();
			return;
		}
		clearTimeout(welcomeTimer);
		welcomeTimer = null;
		socket = ws;
		ws.addEventListener("open", () => {
			if (ws !== socket || stopping) return;
			reconnectDelay = 1_000;
			recoveryDelay = 1_000;
			void sendHello();
			void flushAcks();
		});
		ws.addEventListener("message", (event) => {
			if (ws !== socket || ws.readyState !== 1 || stopping) return;
			let frame;
			try {
				frame = JSON.parse(String(event.data));
			} catch {
				return;
			}
			if (frame.type === "snapshot" && frame.protocolVersion === 4 && config.backend === "v2") {
				try {
					hub.snapshot(frame, config);
				} catch { ws.close(); }
			} else if (frame.type === "deliver") {
				void deliver(frame);
			} else if (frame.type === "welcome") {
				let dirty;
				try { dirty = hub.welcome(ws, frame, config, agents); } catch { ws.close(); return; }
				clearTimeout(welcomeTimer);
				welcomeTimer = null;
				if (dirty) void sendHello();
				void flushAcks();
			} else if (frame.type === "error" && hub.v4) {
				ws.close();
			} else if (frame.type === "ping") {
				try {
					ws.send(JSON.stringify({ type: "pong" }));
				} catch {
					/* ignore */
				}
			}
		});
		ws.addEventListener("close", () => {
			if (socket !== ws) return;
			socket = null;
			clearTimeout(welcomeTimer);
			welcomeTimer = null;
			hub.detach();
			// The hub socket may have dropped while its HTTP API is still up
			// (process/network flap); retry queued receipts immediately.
			if (!hub.v4) void flushAcks();
			scheduleReconnect();
		});
		ws.addEventListener("error", () => {
			try {
				ws.close();
			} catch {
				/* ignore */
			}
		});
	}

	function scheduleReconnect() {
		if (stopping || reconnectTimer) return;
		reconnectTimer = setTimeout(async () => {
			reconnectTimer = null;
			if (stopped()) return;
			if (await healthy().catch(error => { ctx.logger.warn(String(error)); return false; })) {
				if (stopped()) return;
				connect();
			} else if (!stopped()) {
				scheduleReconnect();
			}
		}, reconnectDelay);
		reconnectTimer.unref?.();
		reconnectDelay = Math.min(reconnectDelay * 2, 30_000);
	}

	function scheduleRecovery() {
		if (stopping || recoveryTimer) return;
		recoveryTimer = setTimeout(() => {
			recoveryTimer = null;
			void recoverConnection();
		}, recoveryDelay);
		recoveryTimer.unref?.();
		recoveryDelay = Math.min(recoveryDelay * 2, 30_000);
	}

	/** Initial/ongoing hub recovery: a hub that is absent at plugin start (or
	 *  that later goes away) is retried indefinitely until shutdown. */
	async function recoverConnection() {
		if (stopped() || recovering) return;
		recovering = true;
		try {
			await ensureDaemon();
			if (stopped()) return;
			if (!socket || socket.readyState > 1) connect();
			if (socket?.readyState === 1) void flushAcks();
		} catch (error) {
			if (stopped()) return;
			ctx.logger?.warn?.(`[open-agent-bridge] daemon unavailable: ${String(error?.message ?? error)}`);
			scheduleRecovery();
		} finally {
			recovering = false;
		}
	}

	// ── Tools ─────────────────────────────────────────────────────────────────

	const callerId = (exec) => {
		if (!exec?.agent) throw new Error("this tool needs a calling agent session");
		const id = String(exec.agent.id);
		if (hub.v4 && agents.get(id) !== exec.agent) throw new Error("Calling DSH session has changed");
		return id;
	};

	const v2 = v2Client(call, () => config.identity, () => endpointGeneration);

	ctx.tools.register(
		defineTool({
			name: "bridge_list_agents",
			description:
				"List every session on the open-agent-bridge hub (this and other DSH processes, plus MCP clients), " +
				"with runtime status. Use it before bridge_send_agent_message.",
			parameters: { includeOffline: { type: "boolean", description: "Include sessions with no live process (default true)." } },
			output: jsonOutput,
			async execute(args, exec) {
				const me = callerId(exec);
				if (config.backend === "v2") return v2.list(me, agents, args?.includeOffline !== false);
				const rows = await call(`/agents?identity=${encodeURIComponent(config.identity)}&includeOffline=${args?.includeOffline === false ? "false" : "true"}`);
				return rows.map((row) => ({
					agentId: row.agentId,
					title: row.name,
					project: row.project,
					identity: row.identity,
					kind: row.kind,
					status: agents.get(row.agentId)?.status ?? (row.online ? "online" : "offline"),
					self: row.agentId === me,
				}));
			},
		}),
	);

	ctx.tools.register(
		defineTool({
			name: "bridge_send_agent_message",
			description:
				"Send a message to another session through the bridge. Default is followup (a new turn); " +
				"steer/inject apply to running DSH targets. V2 requires an online bridge connection.",
			parameters: {
				to: { type: "string", required: true, description: "Target session id (from bridge_list_agents)." },
				content: { type: "string", required: true, description: "Message text." },
				mode: { type: "string", enum: ["followup", "inject", "steer"], description: "Default followup." },
				expectsResponse: { type: "boolean", description: "Request a reply (V2 defaults to true)." },
			},
			output: jsonOutput,
			async execute(args, exec) {
				const me = callerId(exec);
				if (!args?.to || String(args.to) === me) throw new Error("pick a different target session");
				if (config.backend === "v2") return v2.send(me, titleOf(exec.agent), args, exec.callId);
				const body = await call("/channel/messages", {
					method: "POST",
					body: JSON.stringify({
						fromAgentId: me,
						fromAgentName: titleOf(exec.agent),
						toAgentId: String(args.to),
						content: String(args.content ?? ""),
						mode: args.mode ?? "followup",
						identity: config.identity,
						expectsResponse: args.expectsResponse ?? false,
						requiresAck: true,
					}),
				});
				return {
					messageId: body.message.messageId,
					conversationId: body.message.conversationId,
					state: body.message.state,
					delivered: body.delivered,
					text: body.delivered ? "Queued at the target session (transport evidence only)." : "Stored; the target is offline and will be delivered when it connects.",
				};
			},
		}),
	);

	ctx.tools.register(
		defineTool({
			name: "bridge_inbox",
			description: "Read unread bridge conversations for this session, with a ready-to-use reply address.",
			parameters: {
				pendingOnly: { type: "boolean", description: "Hide failed/discarded messages (default true)." },
				limit: { type: "number", description: "Max conversations (default 25)." },
			},
			output: jsonOutput,
			async execute(args, exec) {
				const me = callerId(exec);
				if (config.backend === "v2") return v2.inbox(me, args);
				return call(
					`/channel/conversations?agentId=${encodeURIComponent(me)}&identity=${encodeURIComponent(config.identity)}&pendingOnly=${args?.pendingOnly === false ? "false" : "true"}&limit=${Number(args?.limit ?? 25)}`,
				);
			},
		}),
	);

	ctx.tools.register(
		defineTool({
			name: "bridge_reply",
			description: "Reply to an inbound bridge message inside its conversation.",
			parameters: {
				messageId: { type: "string", required: true, description: "messageId from bridge_inbox.replyWith." },
				content: { type: "string", required: true, description: "Reply text." },
			},
			output: jsonOutput,
			async execute(args, exec) {
				const me = callerId(exec);
				if (config.backend === "v2") return v2.reply(me, titleOf(exec.agent), args, exec.callId);
				const original = await call(`/channel/messages/${encodeURIComponent(args.messageId)}`);
				const body = await call("/channel/messages", {
					method: "POST",
					body: JSON.stringify({
						fromAgentId: me,
						fromAgentName: titleOf(exec.agent),
						toAgentId: original.fromAgentId,
						conversationId: original.conversationId,
						replyTo: original.messageId,
						content: String(args.content ?? ""),
						identity: config.identity,
						requiresAck: true,
					}),
				});
				return { messageId: body.message.messageId, conversationId: body.message.conversationId, state: body.message.state };
			},
		}),
	);

	ctx.tools.register(
		defineTool({
			name: "bridge_receipts",
			description: "Receipt trail for one message. V2 records native acceptance, replies and failures.",
			parameters: { messageId: { type: "string", required: true, description: "Message id." } },
			output: jsonOutput,
			async execute(args) {
				if (config.backend === "v2") return v2.receipts(args.messageId);
				return call(`/channel/messages/${encodeURIComponent(args.messageId)}/receipts`);
			},
		}),
	);

	ctx.tools.register(
		defineTool({
			name: "bridge_clear",
			description: "Mark displayed messages read by ID on V2; omit IDs to mark the conversation or whole inbox read.",
			parameters: {
				conversationId: { type: "string" },
				messageIds: { type: "array", items: { type: "string" }, description: "IDs from the displayed inbox; V2 only." },
			},
			output: jsonOutput,
			async execute(args, exec) {
				const me = callerId(exec);
				if (config.backend === "v2") return v2.clear(me, args?.conversationId, args?.messageIds);
				if (args?.messageIds !== undefined) throw new Error("Precise mark-read requires the V2 Hub.");
				return call("/channel/read", {
					method: "POST",
					body: JSON.stringify({ agentId: me, identity: config.identity, conversationId: args?.conversationId }),
				});
			},
		}),
	);

	// ── Lifecycle ─────────────────────────────────────────────────────────────

	ctx.on?.("agent/created", () => scheduleCatalogSync());
	ctx.on?.("agent/disposed", () => scheduleCatalogSync());

	settingsStarted = true;
	void recoverConnection();

	function stopLifecycle() {
		if (stopPromise) return stopPromise;
		stopping = true;
		shutdownController.abort();
		hub.close();
		clearTimeout(reconnectTimer);
		clearTimeout(catalogTimer);
		clearTimeout(welcomeTimer);
		clearTimeout(recoveryTimer);
		clearTimeout(ackTimer);
		reconnectTimer = null;
		catalogTimer = null;
		recoveryTimer = null;
		ackTimer = null;
		stopPromise = (async () => {
			// Reap the hub this plugin started before releasing sockets/receipts.
			// A pending ensureDaemon sees the abort/stopping flag and cannot spawn.
			await reapOwnedDaemon();
			pendingAcks.clear();
			completedAcks.clear();
			for (const abort of reconcilers.values()) abort.abort();
			reconcilers.clear();
			inflight.clear();
			knownAccepted.clear();
			try {
				socket?.close();
			} catch {
				/* ignore */
			}
			socket = null;
			const handles = [...resumed.values()];
			resumed.clear();
			await Promise.allSettled(
				handles.map(async (pending) => {
					const handle = await pending;
					await (handle?.dispose?.() ?? handle?.agent?.dispose?.());
				}),
			);
		})();
		return stopPromise;
	}

	ctx.effect(
		() => async () => {
			await stopLifecycle();
		},
		"dsh-open-agent-bridge: socket, receipts and resumed sessions",
	);
}
