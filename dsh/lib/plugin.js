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
import { deliverToAgent, reconcileReceipt } from "./delivery.js";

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
	let config = { registryUrl: process.env.DSH_BRIDGE_URL ?? "http://127.0.0.1:7517", identity: process.env.DSH_BRIDGE_IDENTITY ?? "global", autoStart: true, autoResumeOffline: true };
	if (typeof ctx.inject === "function") {
		installSettingsSection(ctx, SETTINGS_NAMESPACE, SETTINGS_SCHEMA, config, {
			setSource(source) {
				config = source;
			},
			onChange() {},
		});
	}

	const resumed = new Map();
	const reconcilers = new Map();
	let socket = null;
	let reconnectTimer = null;
	let catalogTimer = null;
	let reconnectDelay = 1_000;
	let stopping = false;
	let starting = null;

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
		return config.registryUrl.replace(/\/+$/, "");
	}

	async function healthy() {
		try {
			const response = await fetch(`${base()}/health`, { signal: AbortSignal.timeout(1_500) });
			return response.ok;
		} catch {
			return false;
		}
	}

	async function ensureDaemon() {
		if (await healthy()) return;
		if (!config.autoStart) throw new Error(`bridge daemon is not reachable at ${base()}`);
		if (!starting) {
			const url = new URL(base());
			const port = url.port || "7517";
			const child = spawn(process.execPath, [BIN, "serve", "--host", url.hostname, "--port", port], {
				detached: true,
				stdio: "ignore",
				env: { ...process.env, DSH_BRIDGE_IDENTITY: config.identity },
			});
			child.unref();
			starting = (async () => {
				const deadline = Date.now() + 10_000;
				while (Date.now() < deadline) {
					if (await healthy()) return;
					await new Promise((r) => setTimeout(r, 200));
				}
				throw new Error(`could not start the bridge daemon at ${base()}`);
			})().finally(() => {
				starting = null;
			});
		}
		await starting;
	}

	async function call(path, init = {}) {
		const request = () =>
			fetch(`${base()}${path}`, {
				...init,
				headers: { "content-type": "application/json", ...(init.headers ?? {}) },
				signal: AbortSignal.timeout(15_000),
			});
		let response;
		try {
			response = await request();
		} catch {
			await ensureDaemon();
			response = await request();
		}
		const body = await response.json().catch(() => ({}));
		if (!response.ok) throw new Error(body?.error ?? `bridge returned ${response.status}`);
		return body;
	}

	async function sendAck(messageId, state, detail = "", actorId = "") {
		try {
			await call("/channel/acks", {
				method: "POST",
				body: JSON.stringify({ messageId, state, actorId, actorType: "client", detail }),
			});
		} catch (error) {
			ctx.logger?.warn?.(`[open-agent-bridge] ack ${state} for ${messageId} failed: ${String(error?.message ?? error)}`);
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

	async function deliver(frame) {
		const message = frame.message;
		const sessionId = String(frame.sessionId ?? message?.toAgentId ?? "");
		if (!message || !sessionId) return;

		let agent;
		try {
			agent = agents.get(sessionId) ?? (await resumeAgent(sessionId));
		} catch (error) {
			await sendAck(message.messageId, "failed", `could not resolve session: ${String(error?.message ?? error)}`);
			return;
		}

		let result;
		try {
			result = deliverToAgent(agent, message, { createMessage });
		} catch (error) {
			await sendAck(message.messageId, "failed", `native delivery rejected: ${String(error?.message ?? error)}`);
			return;
		}

		await sendAck(
			message.messageId,
			"accepted",
			`${result.mode}${result.downgradedFrom ? ` (downgraded from ${result.downgradedFrom}: target not running)` : ""}${result.nativeMessageId ? `, native ${result.nativeMessageId}` : ""}`,
			sessionId,
		);

		const abort = new AbortController();
		reconcilers.set(message.messageId, abort);
		reconcileReceipt({
			agent,
			messageId: result.nativeMessageId ?? message.messageId,
			onState: (state) => sendAck(message.messageId, state, "inbox transition observed", sessionId),
			signal: abort.signal,
		})
			.catch(() => {})
			.finally(() => reconcilers.delete(message.messageId));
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
			void sendHello();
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
			if (await healthy()) {
				connect();
			} else {
				scheduleReconnect();
			}
		}, reconnectDelay);
		reconnectTimer.unref?.();
		reconnectDelay = Math.min(reconnectDelay * 2, 30_000);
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

	ensureDaemon()
		.then(() => connect())
		.catch((error) => ctx.logger?.warn?.(`[open-agent-bridge] daemon unavailable: ${String(error?.message ?? error)}`));

	ctx.effect(
		() => async () => {
			stopping = true;
			clearTimeout(reconnectTimer);
			clearTimeout(catalogTimer);
			for (const abort of reconcilers.values()) abort.abort();
			reconcilers.clear();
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
		},
		"dsh-open-agent-bridge: socket, receipts and resumed sessions",
	);
}
