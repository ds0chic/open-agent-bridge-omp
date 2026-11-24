// open-agent-bridge plugin for DeepSeek Harness.
//
// Host half only: every live Agent session in this process joins the bridge over
// a WebSocket, receives `deliver` frames and turns them into native agent input
// (`followup` / `steer` / `inject`), and reports delivery receipts. Routing,
// persistence and the MCP surface live in the separate `dsh-bridge` daemon, so
// sessions in different DSH processes (and non-DSH MCP clients) share one hub.
//
// Cross-process delivery is the point of this plugin: a message addressed to a
// session that this process has not loaded yet is resumed through the public
// `agents.resume()` API and then delivered, exactly like `dsh-agent-message`
// does inside one process.
import { spawn } from "node:child_process";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { createUserMessage, freezeMessage } from "@deepseek-ai/dsh-llm/message";
import { installSettingsSection } from "@deepseek-ai/dsh-settings";
import { defineTool } from "@deepseek-ai/dsh-tools";
import z from "@deepseek-ai/schemastery";
import { deliverToAgent, findNativeDelivery, reconcileReceipt } from "./delivery.js";

export const name = "dsh-open-agent-bridge";
export const inject = ["agents", "tools", "sessionQuery"];

const BIN = resolve(dirname(fileURLToPath(import.meta.url)), "../bin/dsh-bridge.js");
const SETTINGS_NAMESPACE = "open-agent-bridge";
const SETTINGS_SCHEMA = z.object({
	registryUrl: z.string().default(process.env.DSH_BRIDGE_URL ?? "http://127.0.0.1:7517"),
	identity: z.string().default(process.env.DSH_BRIDGE_IDENTITY ?? "global"),
	autoStart: z.boolean().default(true),
	autoResumeOffline: z.boolean().default(true),
});

const text = (value) => [{ type: "text", text: typeof value === "string" ? value : JSON.stringify(value, null, 2) }];
const jsonOutput = { schema: { type: "json" }, render: (_args, value) => text(value) };

export function apply(ctx) {
	const agents = ctx.agents;
	const defaultConfig = {
		registryUrl: process.env.DSH_BRIDGE_URL ?? "http://127.0.0.1:7517",
		identity: process.env.DSH_BRIDGE_IDENTITY ?? "global",
		autoStart: true,
		autoResumeOffline: true,
	};
	let config = defaultConfig;
	let settingsStarted = false;
	// installSettingsSection hands back a getter, not a value: keep it and read
	// the current section whenever the host reports a change.
	let readSettings = () => defaultConfig;
	function adoptSettings() {
		const previous = config;
		config = readSettings() ?? defaultConfig;
		if (!settingsStarted) return; // install-time callbacks run before wiring
		if (stopped()) return;
		const endpointChanged = previous.registryUrl !== config.registryUrl || previous.identity !== config.identity;
		if (endpointChanged) {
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
	const confirmedAcks = new Set();
	const shutdownController = new AbortController();
	let socket = null;
	let reconnectTimer = null;
	let catalogTimer = null;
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
		const registryUrl = config.registryUrl ?? defaultConfig.registryUrl;
		return registryUrl.replace(/\/+$/, "");
	}

	function healthSignal() {
		const timeout = AbortSignal.timeout(1_500);
		return typeof AbortSignal.any === "function" ? AbortSignal.any([timeout, shutdownController.signal]) : timeout;
	}

	async function healthy() {
		try {
			const response = await fetch(`${base()}/health`, { signal: healthSignal() });
			return response.ok;
		} catch {
			return false;
		}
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
		if (!config.autoStart) throw new Error(`bridge daemon is not reachable at ${base()}`);
		if (!starting) {
			const url = new URL(base());
			const port = url.port || "7517";
			if (stopped()) throw stoppedError();
			// A settings endpoint change must not strand the previous owned hub.
			await reapOwnedDaemon();
			if (stopped()) throw stoppedError();
			const child = spawn(process.execPath, [BIN, "serve", "--host", url.hostname, "--port", port], {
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

	async function call(path, init = {}) {
		const request = () =>
			fetch(`${base()}${path}`, {
				...init,
				headers: { "content-type": "application/json", ...(init.headers ?? {}) },
				signal: callSignal(),
			});
		let response;
		try {
			response = await request();
		} catch {
			if (stopped()) throw stoppedError();
			await ensureDaemon();
			if (stopped()) throw stoppedError();
			response = await request();
		}
		const body = await response.json().catch(() => ({}));
		if (!response.ok) throw new Error(body?.error ?? `bridge returned ${response.status}`);
		return body;
	}

	/** Queue one receipt and try to land it; the queue coalesces by message+state
	 *  and survives hub outages until it is acknowledged or the plugin stops. */
	function queueAck(messageId, state, detail = "", actorId = "") {
		if (stopping || !messageId) return;
		const key = `${messageId}|${state}`;
		if (confirmedAcks.has(key)) return;
		pendingAcks.set(key, { messageId, state, detail, actorId });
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
		ackTimer = setTimeout(() => {
			ackTimer = null;
			void flushAcks();
		}, ackDelay);
		ackTimer.unref?.();
		ackDelay = Math.min(ackDelay * 2, 30_000);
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
				if (await ackAlreadyRecorded(ack)) {
					if (pendingAcks.get(key) === ack) pendingAcks.delete(key);
					confirmedAcks.add(key);
					continue;
				}
				try {
					await call("/channel/acks", {
						method: "POST",
						body: JSON.stringify({
							messageId: ack.messageId,
							state: ack.state,
							actorId: ack.actorId,
							actorType: "client",
							detail: ack.detail,
						}),
					});
					if (pendingAcks.get(key) === ack) pendingAcks.delete(key);
					confirmedAcks.add(key);
					ackDelay = 1_000;
				} catch (error) {
					if (stopping) return;
					ctx.logger?.warn?.(
						`[open-agent-bridge] ack ${ack.state} for ${ack.messageId} failed (queued): ${String(error?.message ?? error)}`,
					);
					scheduleAckFlush();
					return;
				}
			}
		} finally {
			flushingAcks = false;
			if (!stopping && pendingAcks.size > 0 && !ackTimer) void flushAcks();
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

	function startReconcile(agent, messageId, nativeMessageId, sessionId) {
		if (stopping || reconcilers.has(messageId)) return;
		const abort = new AbortController();
		reconcilers.set(messageId, abort);
		reconcileReceipt({
			agent,
			messageId: nativeMessageId ?? messageId,
			onState: (state) => queueAck(messageId, state, "inbox transition observed", sessionId),
			signal: abort.signal,
		})
			.catch((error) => {
				ctx.logger?.warn?.(
					`[open-agent-bridge] receipt reconciliation failed for ${messageId}: ${String(error?.message ?? error)}`,
				);
			})
			.finally(() => reconcilers.delete(messageId));
	}

	async function deliver(frame) {
		const message = frame.message;
		const sessionId = String(frame.sessionId ?? message?.toAgentId ?? "");
		if (stopping || !message || !sessionId || !message.messageId) return;

		const pending = inflight.get(message.messageId);
		if (pending) {
			// A concurrent duplicate frame shares this attempt; the first one ACKs.
			await pending.catch(() => {});
			return;
		}
		const task = runDelivery(message, sessionId);
		inflight.set(message.messageId, task);
		try {
			await task;
		} catch (error) {
			ctx.logger?.warn?.(
				`[open-agent-bridge] delivery ${message.messageId} failed: ${String(error?.message ?? error)}`,
			);
		} finally {
			if (inflight.get(message.messageId) === task) inflight.delete(message.messageId);
		}
	}

	async function runDelivery(message, sessionId) {
		const messageId = message.messageId;
		const known = knownAccepted.get(messageId);
		if (known) {
			// ACK loss/replay: the native turn already exists for this message.
			queueAck(
				messageId,
				"accepted",
				`already accepted${known.nativeMessageId ? `, native ${known.nativeMessageId}` : ""}`,
				sessionId,
			);
			startReconcile(known.agent, messageId, known.nativeMessageId, sessionId);
			return;
		}

		let agent;
		try {
			agent = agents.get(sessionId);
			if (!agent) {
				if (!config.autoResumeOffline) {
					queueAck(messageId, "failed", "target is offline and autoResumeOffline is disabled", sessionId);
					return;
				}
				agent = await resumeAgent(sessionId);
			}
		} catch (error) {
			queueAck(messageId, "failed", `could not resolve session: ${String(error?.message ?? error)}`, sessionId);
			return;
		}
		if (stopping) return;

		let result;
		try {
			result = deliverToAgent(agent, message, { createMessage });
		} catch (error) {
			queueAck(messageId, "failed", `native delivery rejected: ${String(error?.message ?? error)}`, sessionId);
			return;
		}

		if (result.acceptance) {
			try {
				await result.acceptance;
			} catch (error) {
				queueAck(messageId, "failed", `native delivery rejected: ${String(error?.message ?? error)}`, sessionId);
				return;
			}
			if (stopping) return;
		}

		const stored = findNativeDelivery(agent, messageId);
		const nativeMessageId = stored?.id ?? result.nativeMessageId;
		knownAccepted.set(messageId, { nativeMessageId, agent });
		const modeDetail = `${result.mode}${result.downgradedFrom ? ` (downgraded from ${result.downgradedFrom}: target not running)` : ""}`;
		queueAck(
			messageId,
			"accepted",
			`${result.alreadyAccepted ? "already accepted" : modeDetail}${nativeMessageId ? `, native ${nativeMessageId}` : ""}`,
			sessionId,
		);
		startReconcile(agent, messageId, nativeMessageId, sessionId);
	}

	// ── Catalog + socket ──────────────────────────────────────────────────────

	async function catalog() {
		const live = agents.list().map((agent) => String(agent.id));
		const sessions = new Map();
		for (const id of live) sessions.set(id, { sessionId: id, title: titleOf(agents.get(id)) });
		const query = sessionQuery();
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
		if (!socket || socket.readyState !== 1) return;
		const entries = await catalog();
		socket.send(
			JSON.stringify({
				type: "hello",
				pid: process.pid,
				host: "127.0.0.1",
				identity: config.identity,
				processName: `dsh-${process.pid}`,
				sessions: entries.filter((e) => agents.get(e.sessionId)).map((e) => e.sessionId),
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
			ws = new WebSocket(url);
		} catch (error) {
			ctx.logger?.warn?.(`[open-agent-bridge] socket open failed: ${String(error?.message ?? error)}`);
			scheduleReconnect();
			return;
		}
		socket = ws;
		ws.addEventListener("open", () => {
			reconnectDelay = 1_000;
			recoveryDelay = 1_000;
			void sendHello();
			void flushAcks();
		});
		ws.addEventListener("message", (event) => {
			let frame;
			try {
				frame = JSON.parse(String(event.data));
			} catch {
				return;
			}
			if (frame.type === "deliver") {
				void deliver(frame);
			} else if (frame.type === "welcome") {
				void flushAcks();
			} else if (frame.type === "ping") {
				try {
					ws.send(JSON.stringify({ type: "pong" }));
				} catch {
					/* ignore */
				}
			}
		});
		ws.addEventListener("close", () => {
			if (socket === ws) socket = null;
			// The hub socket may have dropped while its HTTP API is still up
			// (process/network flap); retry queued receipts immediately.
			void flushAcks();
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
			if (await healthy()) {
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
		return String(exec.agent.id);
	};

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
				"steer/inject only apply to a running target. Cross-process delivery and offline resume are handled by the bridge.",
			parameters: {
				to: { type: "string", required: true, description: "Target session id (from bridge_list_agents)." },
				content: { type: "string", required: true, description: "Message text." },
				mode: { type: "string", enum: ["followup", "inject", "steer"], description: "Default followup." },
			},
			output: jsonOutput,
			async execute(args, exec) {
				const me = callerId(exec);
				if (!args?.to || String(args.to) === me) throw new Error("pick a different target session");
				const body = await call("/channel/messages", {
					method: "POST",
					body: JSON.stringify({
						fromAgentId: me,
						fromAgentName: titleOf(exec.agent),
						toAgentId: String(args.to),
						content: String(args.content ?? ""),
						mode: args.mode ?? "followup",
						identity: config.identity,
						expectsResponse: false,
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
			description:
				"Receipt trail for one message: queued → routed → accepted → claimed → settled, or failed/discarded.",
			parameters: { messageId: { type: "string", required: true, description: "Message id." } },
			output: jsonOutput,
			async execute(args) {
				return call(`/channel/messages/${encodeURIComponent(args.messageId)}/receipts`);
			},
		}),
	);

	ctx.tools.register(
		defineTool({
			name: "bridge_clear",
			description: "Mark bridge conversations read for this session (all, or one conversation).",
			parameters: { conversationId: { type: "string", description: "Optional conversation id." } },
			output: jsonOutput,
			async execute(args, exec) {
				const me = callerId(exec);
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
		clearTimeout(reconnectTimer);
		clearTimeout(catalogTimer);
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
			confirmedAcks.clear();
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
