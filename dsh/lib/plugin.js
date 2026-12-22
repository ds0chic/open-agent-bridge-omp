// open-agent-bridge plugin for DeepSeek Harness.
//
// Host half only: every live Agent session in this process joins the bridge over
// a WebSocket, receives `deliver` frames and turns them into native agent input
// (`followup` / `steer` / `inject`), and reports delivery receipts. Routing,
// persistence and the MCP surface live in the Rust OAB Hub (`oab-server`), so
// sessions in different DSH processes (and non-DSH MCP clients) share one hub.
// The Hub registers and routes only loaded sessions.
import { spawn } from "node:child_process";
import { createUserMessage, freezeMessage } from "@deepseek-ai/dsh-llm/message";
import { installSettingsSection } from "@deepseek-ai/dsh-settings";
import { defineTool } from "@deepseek-ai/dsh-tools";
import z from "@deepseek-ai/schemastery";
import { deliverToAgent, findNativeDelivery, reconcileReceipt } from "./delivery.js";
import { v2Client } from "./v2.js";
import { Hub, profileOf } from "./hub.js";

export const name = "dsh-open-agent-bridge";
export const inject = ["agents", "tools"];

const SETTINGS_NAMESPACE = "open-agent-bridge";
const SETTINGS_SCHEMA = z.object({
	registryUrl: z.string().default(""),
	identity: z.string().default(process.env.DSH_BRIDGE_IDENTITY ?? process.env.AGENT_BRIDGE_IDENTITY ?? "global"),
	profile: z.string().default(process.env.OAB_PROFILE ?? "default"),
	autoStart: z.boolean().default(true),
});

// `backend` is no longer a setting, but a stored section keeps unknown keys. A
// deployment that chose the removed Node Hub must not silently join another one.
function assertBackend(config) {
	const backend = config.backend || process.env.DSH_BRIDGE_BACKEND || "v2";
	if (backend === "v2") return;
	const reason = backend === "standalone" ? "was removed together with the Node dsh-bridge Hub" : "is not supported";
	throw Object.assign(
		new Error(`backend "${backend}" ${reason}. Delete the "backend" key from the plugin's stored settings (the settings form no longer shows it) or unset DSH_BRIDGE_BACKEND to use the Rust OAB Hub`),
		{ code: "UNSUPPORTED_BACKEND" },
	);
}

const text = (value) => [{ type: "text", text: typeof value === "string" ? value : JSON.stringify(value, null, 2) }];
const jsonOutput = { schema: { type: "json" }, render: (_args, value) => text(value) };

export function apply(ctx) {
	const agents = ctx.agents;
	const hub = new Hub();
	const defaultConfig = {
		registryUrl: "",
		identity: process.env.DSH_BRIDGE_IDENTITY ?? process.env.AGENT_BRIDGE_IDENTITY ?? "global",
		profile: process.env.OAB_PROFILE ?? "default",
		autoStart: true,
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
	let unavailable;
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
		assertBackend(config);
		if (profileOf(config) !== "default" && !config.registryUrl
			&& !process.env.OAB_BACKEND_URL && !process.env.AGENT_BRIDGE_REGISTRY_URL && !process.env.DSH_BRIDGE_URL) {
			throw new Error("Set registryUrl for a named Hub profile");
		}
		const defaultUrl = process.env.OAB_BACKEND_URL || process.env.AGENT_BRIDGE_REGISTRY_URL || process.env.DSH_BRIDGE_URL || "http://127.0.0.1:4999";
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
		if (health.product !== "open-agent-bridge" || health.protocolMajor !== 2) {
			throw new Error(`Unexpected backend at ${base()}`);
		}
		hub.verify(health.hub, config, endpoint);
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
			const args = ["--headless"];
			if (profileOf(config) !== "default") args.push("--profile", profileOf(config));
			// With its log off, the Hub writes to stderr only why it gives up. So the
			// pipe stays silent while it runs, also when this process dies first.
			const child = spawn(process.env.OAB_SERVER_BIN ?? "oab-server", [...args, "--host", host, "--port", port], {
				stdio: ["ignore", "ignore", "pipe"],
				env: { ...process.env, RUST_LOG: "off", RUST_BACKTRACE: "0", RUST_LIB_BACKTRACE: "0" },
			});
			ownedDaemon = child;
			let stderr = "";
			let failure;
			child.stderr.setEncoding("utf8").on("data", (text) => { stderr = (stderr + text).slice(0, 2_000); });
			const ended = (reason) => {
				if (ownedDaemon === child) ownedDaemon = null;
				failure ??= reason;
			};
			// "close" comes after the last of stderr, "exit" may not.
			child.once("close", (code, signal) => ended(stderr.trim() || `it exited with ${signal ?? code}`));
			child.once("error", (error) => ended(error.message));
			starting = (async () => {
				const deadline = Date.now() + 10_000;
				try {
					while (Date.now() < deadline) {
						if (stopped()) throw stoppedError();
						if (await healthy()) {
							if (stopped()) throw stoppedError();
							return;
						}
						if (failure) throw new Error(`the bridge daemon did not start: ${failure}`);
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
		if (state === "discarded") {
			state = "failed";
			if (hub.v4) detail = "delivery_failed_after_accept: canceled in native inbox";
		} else if (state !== "accepted" && state !== "failed" && state !== "unknown") return;
		const key = JSON.stringify([conversationId, messageId, actorId, attemptCount, state]);
		// Retry the original proof verbatim, including its native detail.
		if (completedAcks.has(key) || pendingAcks.has(key)) return;
		pendingAcks.set(key, { conversationId, messageId, state, detail, actorId, attemptCount });
		void flushAcks();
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
				if (pendingAcks.get(key) !== ack) continue;
				// A reopened socket is not an authenticated owner until welcome.
				// An unloaded session must not block receipts for other sessions.
				if (hub.v4 && !hub.owns(socket, ack.actorId, agents)) continue;
				try {
					const state = !hub.v4 && ack.state === "accepted" ? "displayed_to_client" : ack.state;
					const saved = await call("/channel/ack", {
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
						// Hubs before 2.3 record an unknown outcome as a failure.
						|| (saved.state !== state && !(state === "unknown" && saved.state === "failed"))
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

		const agent = agents.get(sessionId);
		if (!agent) {
			acknowledge("failed", "delivery_failed_pre_native: target is no longer loaded");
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

	function sendHello() {
		const ws = socket;
		if (ws?.readyState !== 1) return;
		// Only loaded sessions are ever advertised; history is not enumerated.
		const loaded = agents.list();
		const sessions = loaded.map((agent) => String(agent.id));
		if (!hub.offer(ws, sessions, agents)) return;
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
				catalog: sessions,
				names: Object.fromEntries(loaded.map((agent) => [String(agent.id), titleOf(agent)]).filter(([, title]) => title)),
				projects: Object.fromEntries(sessions.map((id) => [id, ""])),
			}),
		);
	}

	function scheduleCatalogSync() {
		if (catalogTimer) return;
		catalogTimer = setTimeout(() => {
			catalogTimer = null;
			sendHello();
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
			sendHello();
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
			if (frame.type === "snapshot" && frame.protocolVersion === 4) {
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
				if (dirty) sendHello();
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
			unavailable = undefined;
			if (stopped()) return;
			if (!socket || socket.readyState > 1) connect();
			if (socket?.readyState === 1) void flushAcks();
		} catch (error) {
			if (stopped()) return;
			// Retries go on, but the same reason is news only once.
			const reason = String(error?.message ?? error);
			if (reason !== unavailable) ctx.logger?.warn?.(`[open-agent-bridge] daemon unavailable: ${reason}`);
			unavailable = reason;
			// Only a settings change can fix this, and that runs recovery again.
			if (error?.code !== "UNSUPPORTED_BACKEND") scheduleRecovery();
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
				return v2.list(me, agents, args?.includeOffline !== false);
			},
		}),
	);

	ctx.tools.register(
		defineTool({
			name: "bridge_send_agent_message",
			description:
				"Send a message to another session through the bridge. Default is followup (a new turn); " +
				"steer/inject apply to running DSH targets. The target needs an online bridge connection.",
			parameters: {
				to: { type: "string", required: true, description: "Target session id (from bridge_list_agents)." },
				content: { type: "string", required: true, description: "Message text." },
				mode: { type: "string", enum: ["followup", "inject", "steer"], description: "Default followup." },
				expectsResponse: { type: "boolean", description: "Request a reply (default true)." },
			},
			output: jsonOutput,
			async execute(args, exec) {
				const me = callerId(exec);
				if (!args?.to || String(args.to) === me) throw new Error("pick a different target session");
				return v2.send(me, titleOf(exec.agent), args, exec.callId);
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
				return v2.inbox(me, args);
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
				return v2.reply(me, titleOf(exec.agent), args, exec.callId);
			},
		}),
	);

	ctx.tools.register(
		defineTool({
			name: "bridge_receipts",
			description: "Receipt trail for one message: native acceptance, replies and failures.",
			parameters: { messageId: { type: "string", required: true, description: "Message id." } },
			output: jsonOutput,
			async execute(args) {
				return v2.receipts(args.messageId);
			},
		}),
	);

	ctx.tools.register(
		defineTool({
			name: "bridge_clear",
			description: "Mark displayed messages read by ID; omit IDs to mark the conversation or whole inbox read.",
			parameters: {
				conversationId: { type: "string" },
				messageIds: { type: "array", items: { type: "string" }, description: "IDs from the displayed inbox." },
			},
			output: jsonOutput,
			async execute(args, exec) {
				const me = callerId(exec);
				return v2.clear(me, args?.conversationId, args?.messageIds);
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
		})();
		return stopPromise;
	}

	ctx.effect(
		() => async () => {
			await stopLifecycle();
		},
		"dsh-open-agent-bridge: socket and receipts",
	);
}
